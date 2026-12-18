import crypto from 'node:crypto';
import {
  ConfidentialityMask,
  EffectClass,
  EffectRank,
  IntegrityLevel,
  IntegrityRank,
  RankToIntegrity,
} from '@know-mesh/proto';
import type {
  EffectClassName,
  IntegrityLevelName,
  MemoryRecord,
} from '@know-mesh/proto';

export interface ServerToolPolicy {
  tool_id: string;
  effect_class: EffectClassName;
  min_required_integrity: IntegrityLevelName;
  allowed_egress_conf_mask: number;
  allow_step_up: boolean;
}

export interface TurnSecurityContext {
  turn_id: string;
  plugin_id: string;
  integrity_rank: number;
  conf_mask: number;
  read_memory_ids: string[];
  taint_lineage: string[];
}

export interface PendingApprovalTicket {
  ticket_id: string;
  graph_id: string;
  tool_id: string;
  caller_plugin_id: string;
  turn_id: string;
  reason: string;
  taint_lineage: string[];
  payload_digest: string;
  created_at_ms: number;
  resolved: boolean;
  approved: boolean;
}

const DEFAULT_TOOL_POLICIES: ServerToolPolicy[] = [
  {
    tool_id: 'mesh.read_only',
    effect_class: EffectClass.READ_ONLY,
    min_required_integrity: IntegrityLevel.UNTRUSTED_EXTERNAL,
    allowed_egress_conf_mask:
      ConfidentialityMask.WORKSPACE_INTERNAL | ConfidentialityMask.USER_PRIVATE | ConfidentialityMask.SENSITIVE_LOCAL,
    allow_step_up: true,
  },
  {
    tool_id: 'grok_bot.x_research',
    effect_class: EffectClass.READ_ONLY,
    min_required_integrity: IntegrityLevel.UNTRUSTED_EXTERNAL,
    allowed_egress_conf_mask: ConfidentialityMask.PUBLIC | ConfidentialityMask.WORKSPACE_INTERNAL,
    allow_step_up: false,
  },
  {
    tool_id: 'meta_muse.publish_social',
    effect_class: EffectClass.EXTERNAL_MUTATION,
    min_required_integrity: IntegrityLevel.AGENT_INFERRED,
    allowed_egress_conf_mask: ConfidentialityMask.PUBLIC | ConfidentialityMask.WORKSPACE_INTERNAL,
    allow_step_up: true,
  },
  {
    tool_id: 'gemini_spark.workspace_mutate',
    effect_class: EffectClass.EXTERNAL_MUTATION,
    min_required_integrity: IntegrityLevel.AGENT_INFERRED,
    allowed_egress_conf_mask: ConfidentialityMask.WORKSPACE_INTERNAL | ConfidentialityMask.USER_PRIVATE,
    allow_step_up: true,
  },
  {
    tool_id: 'claude_duet.vm_shell_exec',
    effect_class: EffectClass.PRIVILEGED_EXEC,
    min_required_integrity: IntegrityLevel.USER_VERIFIED,
    allowed_egress_conf_mask:
      ConfidentialityMask.WORKSPACE_INTERNAL | ConfidentialityMask.USER_PRIVATE | ConfidentialityMask.SENSITIVE_LOCAL,
    allow_step_up: true,
  },
  {
    tool_id: 'claude_duet.code_draft',
    effect_class: EffectClass.MEMORY_WRITE,
    min_required_integrity: IntegrityLevel.AGENT_INFERRED,
    allowed_egress_conf_mask:
      ConfidentialityMask.WORKSPACE_INTERNAL | ConfidentialityMask.USER_PRIVATE | ConfidentialityMask.SENSITIVE_LOCAL,
    allow_step_up: true,
  },
];

const SECRET_PATTERNS: RegExp[] = [
  /\bsk-ant-[a-zA-Z0-9_-]{12,}\b/g,
  /\bsk-(?:proj-)?[a-zA-Z0-9_-]{16,}\b/g,
  /\bAIza[0-9A-Za-z_-]{20,}\b/g,
  /\bgh[pousr]_[A-Za-z0-9_]{20,}\b/g,
  /\bAKIA[0-9A-Z]{16}\b/g,
  /\bBearer\s+[A-Za-z0-9._-]{20,}\b/gi,
  /-----BEGIN [A-Z ]+ PRIVATE KEY-----[\s\S]*?-----END [A-Z ]+ PRIVATE KEY-----/g,
  /\b(API_KEY|SECRET_KEY|ACCESS_TOKEN|PASSWORD)\s*=\s*['"]?[^\s'"]{8,}['"]?/gi,
];

export function scrubSecrets(text: string): { cleanText: string; redactedCount: number } {
  let clean = text || '';
  let count = 0;
  for (const rx of SECRET_PATTERNS) {
    clean = clean.replace(rx, () => {
      count++;
      return '[REDACTED_SECRET]';
    });
  }
  return { cleanText: clean, redactedCount: count };
}

export function isNamespaceAllowed(requested: string, allowedPatterns: string[]): boolean {
  if (!allowedPatterns || allowedPatterns.length === 0) return false;
  for (const pat of allowedPatterns) {
    if (pat === '*' || pat === requested) return true;
    if (pat.endsWith(':*') && requested.startsWith(pat.slice(0, -1))) return true;
    if (pat.endsWith('.*') && requested.startsWith(pat.slice(0, -1))) return true;
  }
  return false;
}

export class DifcSecurityEngine {
  sharedSecret: string;
  privateKey: crypto.KeyObject;
  publicKey: crypto.KeyObject;
  publicKeyPem: string;
  toolPolicies: Map<string, ServerToolPolicy>;
  pluginCeilings: Map<string, number>;
  pluginNamespaces: Map<string, string[]>;
  turns: Map<string, TurnSecurityContext>;
  tickets: Map<string, PendingApprovalTicket>;

  constructor(sharedSecret = 'know-mesh-dev-secret') {
    this.sharedSecret = sharedSecret;
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    this.privateKey = privateKey;
    this.publicKey = publicKey;
    this.publicKeyPem = publicKey.export({ type: 'spki', format: 'pem' }).toString();
    this.toolPolicies = new Map();
    this.pluginCeilings = new Map();
    this.pluginNamespaces = new Map();
    this.turns = new Map();
    this.tickets = new Map();

    for (const p of DEFAULT_TOOL_POLICIES) {
      this.toolPolicies.set(p.tool_id, p);
    }
  }

  registerToolPolicy(policy: ServerToolPolicy): void {
    this.toolPolicies.set(policy.tool_id, policy);
  }

  verifyAuthToken(pluginId: string, token: string): boolean {
    if (!token) return false;
    // Accept either shared secret or HMAC-SHA256(sharedSecret, pluginId)
    const expectedHmac = crypto
      .createHmac('sha256', this.sharedSecret)
      .update(pluginId)
      .digest('hex');

    const safeEq = (a: string, b: string): boolean => {
      const ba = Buffer.from(a);
      const bb = Buffer.from(b);
      return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
    };

    return safeEq(token, this.sharedSecret) || safeEq(token, expectedHmac);
  }

  registerPluginPolicy(
    pluginId: string,
    sourceIntegrityCeiling: IntegrityLevelName,
    allowedNamespaces: string[],
  ): void {
    const rank = IntegrityRank[sourceIntegrityCeiling] ?? 1;
    this.pluginCeilings.set(pluginId, rank);
    this.pluginNamespaces.set(
      pluginId,
      allowedNamespaces && allowedNamespaces.length > 0 ? allowedNamespaces : ['global', 'project:*'],
    );
  }

  assertNamespaceAllowed(pluginId: string, namespace: string): void {
    const allowed = this.pluginNamespaces.get(pluginId);
    if (!allowed || !isNamespaceAllowed(namespace, allowed)) {
      const err = new Error(`PERMISSION_DENIED: plugin '${pluginId}' not authorized for namespace '${namespace}'`);
      (err as any).grpcCode = 7; // PERMISSION_DENIED
      throw err;
    }
  }

  getOrCreateTurn(turnId: string, pluginId: string, initialIntegrity?: IntegrityLevelName, initialConf = 0): TurnSecurityContext {
    const existing = this.turns.get(turnId);
    if (existing) return existing;
    const ceiling = this.pluginCeilings.get(pluginId) ?? IntegrityRank[IntegrityLevel.AGENT_INFERRED];
    const startRank =
      initialIntegrity !== undefined ? Math.min(ceiling, IntegrityRank[initialIntegrity] ?? ceiling) : ceiling;
    const ctx: TurnSecurityContext = {
      turn_id: turnId,
      plugin_id: pluginId,
      integrity_rank: startRank,
      conf_mask: initialConf,
      read_memory_ids: [],
      taint_lineage: [`init:${pluginId}(${RankToIntegrity[startRank]})`],
    };
    this.turns.set(turnId, ctx);
    return ctx;
  }

  /**
   * Automatic server-side taint accumulation when a turn reads Shared Memory records.
   */
  applyMemoryReadTaint(turnId: string, pluginId: string, records: MemoryRecord[]): TurnSecurityContext {
    const ctx = this.getOrCreateTurn(turnId, pluginId);
    for (const r of records) {
      const rRank = IntegrityRank[r.provenance?.integrity ?? IntegrityLevel.AGENT_INFERRED] ?? 1;
      if (rRank < ctx.integrity_rank) {
        ctx.integrity_rank = rRank;
        ctx.taint_lineage.push(
          `read:${r.memory_id}<-${r.provenance?.author_plugin ?? 'unknown'}(${r.provenance?.integrity})`,
        );
      }
      const rConf = r.provenance?.conf_mask ?? 0;
      if ((ctx.conf_mask | rConf) !== ctx.conf_mask) {
        ctx.conf_mask |= rConf;
        ctx.taint_lineage.push(`conf:${r.memory_id}(mask=${rConf})`);
      }
      if (!ctx.read_memory_ids.includes(r.memory_id)) {
        ctx.read_memory_ids.push(r.memory_id);
      }
    }
    return ctx;
  }

  /**
   * Computes non-escalating provenance for a memory write.
   * Agents can lower trust (declare UNTRUSTED_EXTERNAL) but NEVER launder taint upward.
   */
  computeWriteProvenance(
    turnId: string,
    pluginId: string,
    declaredIntegrity: IntegrityLevelName,
    requestedConfMask: number,
  ): { integrity: IntegrityLevelName; confMask: number; parentMemoryIds: string[] } {
    const ctx = this.getOrCreateTurn(turnId, pluginId);
    const ceiling = this.pluginCeilings.get(pluginId) ?? IntegrityRank[IntegrityLevel.AGENT_INFERRED];
    const declaredRank = IntegrityRank[declaredIntegrity] ?? ceiling;
    const effectiveRank = Math.min(ctx.integrity_rank, declaredRank, ceiling);
    const effectiveConf = ctx.conf_mask | (requestedConfMask || 0);
    return {
      integrity: RankToIntegrity[effectiveRank] ?? IntegrityLevel.UNTRUSTED_EXTERNAL,
      confMask: effectiveConf,
      parentMemoryIds: [...ctx.read_memory_ids],
    };
  }

  /**
   * Non-bypassable server-owned Sink Gate (Biba Integrity + Bell-LaPadula Confidentiality).
   * Rejects exfiltration immediately; mints an Ed25519 step-up ticket if integrity is insufficient.
   */
  evaluateSinkExecution(params: {
    graphId: string;
    toolId: string;
    callerPluginId: string;
    turnId: string;
    stepUpTicketId?: string;
    stepUpSignature?: Buffer;
  }): { allowed: boolean; ticket?: PendingApprovalTicket; exfiltrationError?: string } {
    const toolId = params.toolId || 'mesh.read_only';
    const policy = this.toolPolicies.get(toolId);
    if (!policy) {
      return {
        allowed: false,
        exfiltrationError: `PERMISSION_DENIED: unregistered server tool_id '${toolId}'`,
      };
    }

    const ctx = this.getOrCreateTurn(params.turnId, params.callerPluginId);

    // Rule S2: Bell-LaPadula Confidentiality Egress Check (hard-deny exfiltration)
    const forbiddenBits = ctx.conf_mask & ~policy.allowed_egress_conf_mask;
    if (forbiddenBits !== 0) {
      return {
        allowed: false,
        exfiltrationError: `PERMISSION_DENIED: CONFIDENTIALITY_EGRESS_VIOLATION (turn_conf=${ctx.conf_mask}, allowed=${policy.allowed_egress_conf_mask}, tool=${toolId})`,
      };
    }

    // Rule S1: Biba Integrity Gate for EXTERNAL_MUTATION & PRIVILEGED_EXEC
    const requiredRank = IntegrityRank[policy.min_required_integrity] ?? 1;
    const isHighEffect = (EffectRank[policy.effect_class] ?? 1) >= EffectRank[EffectClass.EXTERNAL_MUTATION];

    if (isHighEffect && ctx.integrity_rank < requiredRank) {
      if (params.stepUpTicketId && params.stepUpSignature && params.stepUpSignature.length > 0) {
        const verified = this.verifyStepUpSignature(params.stepUpTicketId, params.stepUpSignature);
        if (verified) return { allowed: true };
      }

      const ticketId = `apr_${crypto.randomBytes(6).toString('hex')}`;
      const payloadDigest = crypto
        .createHash('sha256')
        .update(`${ticketId}|${params.graphId}|${toolId}|${ctx.read_memory_ids.join(',')}`)
        .digest('hex');

      const ticket: PendingApprovalTicket = {
        ticket_id: ticketId,
        graph_id: params.graphId,
        tool_id: toolId,
        caller_plugin_id: params.callerPluginId,
        turn_id: params.turnId,
        reason: `TAINTED_SESSION_STEP_UP_REQUIRED: turn integrity=${RankToIntegrity[ctx.integrity_rank]} < required=${policy.min_required_integrity} for ${toolId} (${policy.effect_class})`,
        taint_lineage: [...ctx.taint_lineage],
        payload_digest: payloadDigest,
        created_at_ms: Date.now(),
        resolved: false,
        approved: false,
      };
      this.tickets.set(ticketId, ticket);
      return { allowed: false, ticket };
    }

    return { allowed: true };
  }

  /**
   * Helper for local/mobile User Approval UI & CLI to cryptographically sign a step-up grant.
   */
  signStepUpTicket(ticketId: string, approved: boolean): Buffer {
    const ticket = this.tickets.get(ticketId);
    if (!ticket) throw new Error(`Unknown approval ticket: ${ticketId}`);
    const msg = Buffer.from(`${ticket.ticket_id}|${ticket.payload_digest}|${approved ? 'APPROVE' : 'REJECT'}`, 'utf8');
    return crypto.sign(null, msg, this.privateKey);
  }

  verifyStepUpSignature(ticketId: string, signature: Buffer, approved = true): boolean {
    const ticket = this.tickets.get(ticketId);
    if (!ticket) return false;
    const msg = Buffer.from(`${ticket.ticket_id}|${ticket.payload_digest}|${approved ? 'APPROVE' : 'REJECT'}`, 'utf8');
    try {
      return crypto.verify(null, msg, this.publicKey, signature);
    } catch {
      return false;
    }
  }

  resolveTicket(ticketId: string, approved: boolean, signature: Buffer): PendingApprovalTicket {
    const ticket = this.tickets.get(ticketId);
    if (!ticket) {
      const err = new Error(`NOT_FOUND: approval ticket '${ticketId}' does not exist`);
      (err as any).grpcCode = 5;
      throw err;
    }
    if (!this.verifyStepUpSignature(ticketId, signature, approved)) {
      const err = new Error(`PERMISSION_DENIED: invalid Ed25519 signature for ticket '${ticketId}'`);
      (err as any).grpcCode = 7;
      throw err;
    }
    ticket.resolved = true;
    ticket.approved = approved;
    if (approved) {
      const ctx = this.turns.get(ticket.turn_id);
      if (ctx) {
        ctx.integrity_rank = IntegrityRank[IntegrityLevel.USER_VERIFIED];
        ctx.taint_lineage.push(`step_up_approved:${ticketId}`);
      }
    }
    return ticket;
  }
}
