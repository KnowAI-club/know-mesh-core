import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import grpc from '@grpc/grpc-js';
import {
  IntegrityLevel,
  IntegrityRank,
  MemoryTier,
  OutcomeCode,
  RankToIntegrity,
  WireLimits,
  loadPamProto,
} from '@know-mesh/proto';
import type {
  ArtifactRef,
  ContextSlice,
  MeshAuditEvent,
  TaskDispatch,
  TaskGraph,
  TaskNode,
} from '@know-mesh/proto';
import { ArtifactCasStore } from './cas-store.ts';
import { LeaseFenceAndWal } from './lease-fence.ts';
import { SharedMemoryEngine } from './memory-engine.ts';
import { DifcSecurityEngine, scrubSecrets } from './difc-security.ts';
import { BanditUtilityRouter } from './bandit-router.ts';
import {
  DeadlockAndYieldBroker,
  computeIntentFingerprint,
  decomposeCompoundPrompt,
  validateTaskDag,
} from './dag-yield-broker.ts';

export interface ControlPlaneServerOptions {
  dbPath?: string; // ':memory:' or file path
  casDir?: string;
  sharedSecret?: string;
  tcpAddress?: string; // e.g., '0.0.0.0:50051' or '127.0.0.1:0'
  udsPath?: string; // e.g., '/tmp/km-dev/control.sock'
  tls?: {
    rootCerts: Buffer;
    keyCertPairs: Array<{ private_key: Buffer; cert_chain: Buffer }>;
    checkClientCertificate?: boolean;
  };
  onWakePlugin?: (pluginId: string, seqNo: number, dispatch: TaskDispatch) => void;
}

interface ActiveStreamRecord {
  plugin_id: string;
  lease_epoch: number;
  call: grpc.ServerDuplexStream<any, any>;
  receive_credits: number;
  heartbeatTimer?: NodeJS.Timeout;
  rotateTimer?: NodeJS.Timeout;
}

interface GraphRunState {
  graph: TaskGraph;
  caller_plugin_id: string;
  caller_turn_id: string;
  completedOutputs: Map<string, ArtifactRef>;
  dispatchedNodes: Set<string>;
  nodeToAttempt: Map<string, string>;
  nodeToPlugin: Map<string, string>;
  // Maps clarification sub-attempt -> parent suspended attempt
  clarifyWaiters: Map<string, { parentAttemptId: string; parentPluginId: string; continuationRef: ArtifactRef }>;
}

export class ControlPlaneServer {
  db: DatabaseSync;
  cas: ArtifactCasStore;
  leaseWal: LeaseFenceAndWal;
  memory: SharedMemoryEngine;
  security: DifcSecurityEngine;
  router: BanditUtilityRouter;
  broker: DeadlockAndYieldBroker;

  server: grpc.Server;
  activeStreams: Map<string, ActiveStreamRecord>;
  graphs: Map<string, GraphRunState>;
  attemptToMeta: Map<string, { graphId: string; nodeId: string; pluginId: string; pillar: any; isClarification?: boolean }>;
  pendingApprovalGraphs: Map<string, { req: any; graph: TaskGraph }>;
  watchers: Set<{ filterGraphId: string; call: grpc.ServerWritableStream<any, any> }>;
  auditHistory: MeshAuditEvent[];
  onWakePlugin?: (pluginId: string, seqNo: number, dispatch: TaskDispatch) => void;

  boundTcpPort: number;
  boundUdsPath: string;
  private options: ControlPlaneServerOptions;

  constructor(options: ControlPlaneServerOptions = {}) {
    this.options = options;
    const dbPath = options.dbPath ?? ':memory:';
    if (dbPath !== ':memory:') {
      fs.mkdirSync(path.dirname(path.resolve(dbPath)), { recursive: true });
    }
    this.db = new DatabaseSync(dbPath);
    this.db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;');

    const casDir = options.casDir ?? path.join('/tmp', `km-cas-${crypto.randomBytes(4).toString('hex')}`);
    this.cas = new ArtifactCasStore(casDir);
    this.leaseWal = new LeaseFenceAndWal(this.db);
    this.memory = new SharedMemoryEngine(this.db);
    this.security = new DifcSecurityEngine(options.sharedSecret ?? 'know-mesh-dev-secret');
    this.router = new BanditUtilityRouter();
    this.broker = new DeadlockAndYieldBroker();

    this.activeStreams = new Map();
    this.graphs = new Map();
    this.attemptToMeta = new Map();
    this.pendingApprovalGraphs = new Map();
    this.watchers = new Set();
    this.auditHistory = [];
    this.onWakePlugin = options.onWakePlugin;
    this.boundTcpPort = 0;
    this.boundUdsPath = '';

    this.server = new grpc.Server({
      'grpc.max_receive_message_length': WireLimits.MAX_DATA_FRAME_BYTES,
      'grpc.max_send_message_length': WireLimits.MAX_DATA_FRAME_BYTES,
      'grpc.keepalive_permit_without_calls': 1,
      'grpc.http2.min_ping_interval_without_data_ms': 20_000,
    });

    this.registerServices();
  }

  emitAudit(category: string, pluginId: string, graphId: string, summary: string, meta: Record<string, unknown> = {}): void {
    const evt: MeshAuditEvent = {
      ts_ms: Date.now(),
      category,
      plugin_id: pluginId,
      graph_id: graphId,
      summary,
      json_meta: JSON.stringify(meta),
    };
    this.auditHistory.push(evt);
    if (this.auditHistory.length > 500) this.auditHistory.shift();

    for (const w of this.watchers) {
      if (!w.filterGraphId || w.filterGraphId === graphId) {
        try {
          w.call.write(evt);
        } catch {
          this.watchers.delete(w);
        }
      }
    }
  }

  private registerServices(): void {
    const pam = loadPamProto();

    this.server.addService(pam.ControlPlaneService.service, {
      Handshake: (call: any, cb: any) => this.handleHandshake(call, cb),
      OpenControlStream: (call: any) => this.handleOpenControlStream(call),
      SubmitTaskGraph: (call: any, cb: any) => this.handleSubmitTaskGraph(call, cb),
      ReportArtifactFeedback: (call: any, cb: any) => this.handleReportArtifactFeedback(call, cb),
    });

    this.server.addService(pam.ArtifactCasService.service, {
      UploadArtifact: (call: any, cb: any) => this.handleUploadArtifact(call, cb),
      DownloadArtifact: (call: any) => this.handleDownloadArtifact(call),
    });

    this.server.addService(pam.MemoryGovernanceService.service, {
      PutMemory: (call: any, cb: any) => this.handlePutMemory(call, cb),
      QueryMemory: (call: any, cb: any) => this.handleQueryMemory(call, cb),
      LinkMemory: (call: any, cb: any) => this.handleLinkMemory(call, cb),
      InspectRoutes: (call: any, cb: any) => this.handleInspectRoutes(call, cb),
      GrantStepUpApproval: (call: any, cb: any) => this.handleGrantStepUpApproval(call, cb),
      WatchMeshEvents: (call: any) => this.handleWatchMeshEvents(call),
    });
  }

  async start(): Promise<{ tcpPort: number; udsPath: string }> {
    const creds = this.options.tls
      ? grpc.ServerCredentials.createSsl(
          this.options.tls.rootCerts,
          this.options.tls.keyCertPairs,
          this.options.tls.checkClientCertificate ?? false,
        )
      : grpc.ServerCredentials.createInsecure();

    const bindOne = (addr: string): Promise<number> =>
      new Promise((resolve, reject) => {
        this.server.bindAsync(addr, creds, (err, port) => {
          if (err) reject(err);
          else resolve(port);
        });
      });

    if (this.options.tcpAddress) {
      this.boundTcpPort = await bindOne(this.options.tcpAddress);
      this.emitAudit('TRANSPORT', 'pam-core', '', `ControlPlaneServer listening on TCP ${this.options.tcpAddress} (port ${this.boundTcpPort})`);
    }

    if (this.options.udsPath) {
      fs.mkdirSync(path.dirname(this.options.udsPath), { recursive: true });
      if (fs.existsSync(this.options.udsPath)) fs.unlinkSync(this.options.udsPath);
      await bindOne(`unix://${this.options.udsPath}`);
      this.boundUdsPath = this.options.udsPath;
      this.emitAudit('TRANSPORT', 'pam-core', '', `ControlPlaneServer listening on UDS unix://${this.options.udsPath}`);
    }

    if (!this.options.tcpAddress && !this.options.udsPath) {
      this.boundTcpPort = await bindOne('127.0.0.1:0');
    }

    return { tcpPort: this.boundTcpPort, udsPath: this.boundUdsPath };
  }

  async stop(): Promise<void> {
    for (const s of this.activeStreams.values()) {
      if (s.heartbeatTimer) clearInterval(s.heartbeatTimer);
      if (s.rotateTimer) clearTimeout(s.rotateTimer);
      try {
        s.call.end();
      } catch {
        // ignore
      }
    }
    this.activeStreams.clear();
    for (const w of this.watchers) {
      try {
        w.call.end();
      } catch {
        // ignore
      }
    }
    this.watchers.clear();

    await new Promise<void>((resolve) => {
      this.server.tryShutdown(() => {
        this.server.forceShutdown();
        resolve();
      });
    });

    try {
      this.db.close();
    } catch {
      // ignore
    }
    if (this.boundUdsPath && fs.existsSync(this.boundUdsPath)) {
      try {
        fs.unlinkSync(this.boundUdsPath);
      } catch {
        // ignore
      }
    }
  }

  private handleHandshake(call: any, cb: any): void {
    const req = call.request;
    if (req.protocol_version !== WireLimits.PROTOCOL_VERSION) {
      return cb({
        code: grpc.status.FAILED_PRECONDITION,
        message: `ABI mismatch: expected protocol_version=${WireLimits.PROTOCOL_VERSION}, got ${req.protocol_version}`,
      });
    }
    if (!this.security.verifyAuthToken(req.plugin_id, req.auth_token)) {
      return cb({
        code: grpc.status.UNAUTHENTICATED,
        message: `Invalid auth_token for plugin '${req.plugin_id}'`,
      });
    }

    const lease = this.leaseWal.acquireLease(req.plugin_id, req.instance_nonce || 'anon', req.last_acked_seq_no || 0);
    this.security.registerPluginPolicy(
      req.plugin_id,
      req.source_integrity_ceiling || IntegrityLevel.AGENT_INFERRED,
      req.allowed_namespaces || ['global', 'project:*'],
    );
    this.router.registerPlugin({
      pluginId: req.plugin_id,
      supportsYield: Boolean(req.supports_yield),
      maxConcurrency: req.max_concurrency || 2,
      pillars: req.pillars || [],
    });

    // Fence and terminate any previous zombie stream for this plugin_id immediately
    const oldStream = this.activeStreams.get(req.plugin_id);
    if (oldStream && oldStream.lease_epoch < lease.lease_epoch) {
      try {
        oldStream.call.write({
          lease_epoch: oldStream.lease_epoch,
          error: {
            code: 'STALE_LEASE_EPOCH',
            message: `Fenced by new lease_epoch=${lease.lease_epoch}`,
            attempt_id: '',
          },
        });
        oldStream.call.end();
      } catch {
        // ignore
      }
      if (oldStream.heartbeatTimer) clearInterval(oldStream.heartbeatTimer);
      if (oldStream.rotateTimer) clearTimeout(oldStream.rotateTimer);
      this.activeStreams.delete(req.plugin_id);
    }

    this.emitAudit('TRANSPORT', req.plugin_id, '', `Handshake OK (lease_epoch=${lease.lease_epoch}, local_cas=${req.supports_local_cas})`);

    cb(null, {
      session_id: lease.session_id,
      lease_epoch: lease.lease_epoch,
      server_last_acked_seq_no: lease.last_acked_seq_no,
      local_cas_dir: req.supports_local_cas ? this.cas.casDir : '',
      heartbeat_interval_sec: WireLimits.HEARTBEAT_INTERVAL_SEC,
      rotate_stream_after_sec: WireLimits.STREAM_ROTATE_AFTER_SEC,
      public_approval_key_pem: this.security.publicKeyPem,
    });
  }

  private handleOpenControlStream(call: grpc.ServerDuplexStream<any, any>): void {
    let boundPluginId = '';
    let boundEpoch = 0;

    call.on('data', (frame: any) => {
      const approxSize = Buffer.byteLength(JSON.stringify(frame), 'utf8');
      if (approxSize > WireLimits.MAX_CONTROL_FRAME_BYTES) {
        call.write({
          lease_epoch: frame.lease_epoch || 0,
          error: {
            code: 'FRAME_TOO_LARGE',
            message: `Control frame ${approxSize} bytes exceeds 64 KiB cap; use ArtifactCasService`,
            attempt_id: '',
          },
        });
        return;
      }

      const pluginId = frame.plugin_id;
      const epoch = Number(frame.lease_epoch || 0);
      if (!pluginId || !this.leaseWal.isEpochValid(pluginId, epoch)) {
        call.write({
          lease_epoch: epoch,
          error: {
            code: 'STALE_LEASE_EPOCH',
            message: `Rejected frame for '${pluginId}': epoch=${epoch} is stale (active=${this.leaseWal.getActiveEpoch(pluginId)})`,
            attempt_id: '',
          },
        });
        call.end();
        return;
      }

      if (!boundPluginId) {
        boundPluginId = pluginId;
        boundEpoch = epoch;
        const rec: ActiveStreamRecord = {
          plugin_id: pluginId,
          lease_epoch: epoch,
          call,
          receive_credits: 8,
        };
        // 25s application DATA-frame heartbeat preventing proxy idle kill & ENHANCE_YOUR_CALM
        let tick = 0;
        rec.heartbeatTimer = setInterval(() => {
          tick += 1;
          try {
            call.write({
              lease_epoch: epoch,
              heartbeat: { tick, acked_seq_no: 0, active_slots: 0 },
            });
          } catch {
            // ignore
          }
        }, WireLimits.HEARTBEAT_INTERVAL_SEC * 1000);
        rec.heartbeatTimer.unref?.();

        // 15m proactive graceful stream rotation
        rec.rotateTimer = setTimeout(() => {
          try {
            call.write({
              lease_epoch: epoch,
              rotate: { drain_after_seq_no: 0, grace_ms: 10_000 },
            });
          } catch {
            // ignore
          }
        }, WireLimits.STREAM_ROTATE_AFTER_SEC * 1000);
        rec.rotateTimer.unref?.();

        this.activeStreams.set(pluginId, rec);
        this.router.setOnline(pluginId, true);
        this.flushPendingWal(pluginId);
      }

      if (frame.ack) {
        this.leaseWal.ackUpTo(pluginId, frame.ack.acked_seq_no);
        const rec = this.activeStreams.get(pluginId);
        if (rec && frame.ack.receive_credits > 0) {
          rec.receive_credits = frame.ack.receive_credits;
          this.flushPendingWal(pluginId);
        }
      } else if (frame.heartbeat) {
        if (frame.heartbeat.acked_seq_no > 0) {
          this.leaseWal.ackUpTo(pluginId, frame.heartbeat.acked_seq_no);
        }
      } else if (frame.progress) {
        this.emitAudit(
          'DAG',
          pluginId,
          this.attemptToMeta.get(frame.progress.attempt_id)?.graphId ?? '',
          `Progress [${frame.progress.stage}]: ${frame.progress.detail}`,
        );
      } else if (frame.yield) {
        this.handleTaskYield(pluginId, frame.yield);
      } else if (frame.complete) {
        this.handleTaskComplete(pluginId, frame.complete);
      }
    });

    const cleanup = () => {
      if (boundPluginId) {
        const cur = this.activeStreams.get(boundPluginId);
        if (cur && cur.lease_epoch === boundEpoch) {
          if (cur.heartbeatTimer) clearInterval(cur.heartbeatTimer);
          if (cur.rotateTimer) clearTimeout(cur.rotateTimer);
          this.activeStreams.delete(boundPluginId);
          this.router.setOnline(boundPluginId, false);
          this.emitAudit('TRANSPORT', boundPluginId, '', `Plugin stream closed (epoch=${boundEpoch})`);
        }
      }
    };

    call.on('end', () => {
      cleanup();
      call.end();
    });
    call.on('error', cleanup);
    call.on('cancelled', cleanup);
  }

  private flushPendingWal(pluginId: string): void {
    const streamRec = this.activeStreams.get(pluginId);
    if (!streamRec) return;
    const pending = this.leaseWal.getPendingOutbound(pluginId, Math.max(1, streamRec.receive_credits));
    for (const row of pending) {
      const parsed = JSON.parse(row.frame_json);
      if (row.frame_type === 'dispatch') {
        parsed.seq_no = row.seq_no;
        streamRec.call.write({ lease_epoch: streamRec.lease_epoch, dispatch: parsed });
      } else if (row.frame_type === 'resume') {
        parsed.seq_no = row.seq_no;
        streamRec.call.write({ lease_epoch: streamRec.lease_epoch, resume: parsed });
      }
    }
  }

  private handleSubmitTaskGraph(call: any, cb: any): void {
    const req = call.request;
    const callerPlugin = req.caller_plugin_id || 'user-cli';
    const callerTurnId = req.caller_turn_id || `turn_${crypto.randomBytes(5).toString('hex')}`;

    let graph: TaskGraph;
    if (req.compound) {
      graph = decomposeCompoundPrompt(req.compound);
    } else if (req.graph) {
      graph = req.graph;
      if (!graph.graph_id) graph.graph_id = `grp_${crypto.randomBytes(6).toString('hex')}`;
    } else {
      return cb({ code: grpc.status.INVALID_ARGUMENT, message: 'SubmitTaskGraph requires graph or compound' });
    }

    const validation = validateTaskDag(graph);
    if (!validation.valid) {
      return cb({ code: grpc.status.INVALID_ARGUMENT, message: validation.error });
    }

    // Connected-subset feasibility check & DIFC Sink Gate on every node
    const unsatisfied: string[] = [];
    const plannedNodes: string[] = [];

    for (const node of graph.nodes) {
      // DLP scrub node instruction before dispatch
      const { cleanText, redactedCount } = scrubSecrets(node.instruction || '');
      if (redactedCount > 0) {
        node.instruction = cleanText;
        this.emitAudit('DIFC', callerPlugin, graph.graph_id, `DLP redacted ${redactedCount} secret(s) in node ${node.node_id}`);
      }

      // DIFC Sink Check (Server-owned EffectClass + Biba Integrity + Bell-LaPadula Confidentiality)
      const sinkCheck = this.security.evaluateSinkExecution({
        graphId: graph.graph_id,
        toolId: node.target_tool_id || 'mesh.read_only',
        callerPluginId: callerPlugin,
        turnId: callerTurnId,
        stepUpTicketId: req.step_up_ticket_id,
        stepUpSignature: req.step_up_signature,
      });

      if (sinkCheck.exfiltrationError) {
        this.emitAudit('DIFC', callerPlugin, graph.graph_id, sinkCheck.exfiltrationError);
        return cb({ code: grpc.status.PERMISSION_DENIED, message: sinkCheck.exfiltrationError });
      }

      if (!sinkCheck.allowed && sinkCheck.ticket) {
        this.pendingApprovalGraphs.set(sinkCheck.ticket.ticket_id, { req, graph });
        this.emitAudit('APPROVAL', callerPlugin, graph.graph_id, sinkCheck.ticket.reason, {
          ticket_id: sinkCheck.ticket.ticket_id,
          taint_lineage: sinkCheck.ticket.taint_lineage,
        });
        return cb(null, {
          graph_id: graph.graph_id,
          unsatisfied_pillars: [],
          approval_ticket_id: sinkCheck.ticket.ticket_id,
          approval_reason: sinkCheck.ticket.reason,
          planned_nodes: [],
        });
      }

      const candidate = this.resolveNodeCandidate(node);
      if (!candidate) {
        unsatisfied.push(`${node.node_id}:${node.pillar}`);
      } else {
        plannedNodes.push(`${node.node_id}->${candidate.plugin_id}`);
      }
    }

    if (unsatisfied.length > 0) {
      return cb(null, {
        graph_id: graph.graph_id,
        unsatisfied_pillars: unsatisfied,
        approval_ticket_id: '',
        approval_reason: '',
        planned_nodes: plannedNodes,
      });
    }

    this.startGraphExecution(graph, callerPlugin, callerTurnId);

    cb(null, {
      graph_id: graph.graph_id,
      unsatisfied_pillars: [],
      approval_ticket_id: '',
      approval_reason: '',
      planned_nodes: plannedNodes,
    });
  }

  private resolveNodeCandidate(node: TaskNode, excludePlugins?: Set<string>) {
    let candidate = this.router.selectBest({
      pillar: node.pillar,
      reqFeatures: node.req_features,
      optFeatures: node.opt_features,
      explicitPluginId: node.explicit_plugin_id || undefined,
      excludePlugins,
      allowOffline: true, // Durable WAL outbox supports sleeping 24/7 cloud agents
    });

    if (!candidate && node.fallbacks && node.fallbacks.length > 0) {
      for (const fb of node.fallbacks) {
        candidate = this.router.selectBest({
          pillar: fb,
          reqFeatures: 0,
          optFeatures: node.opt_features,
          excludePlugins,
          allowOffline: true,
        });
        if (candidate) break;
      }
    }
    return candidate;
  }

  private startGraphExecution(graph: TaskGraph, callerPluginId: string, callerTurnId: string): void {
    const state: GraphRunState = {
      graph,
      caller_plugin_id: callerPluginId,
      caller_turn_id: callerTurnId,
      completedOutputs: new Map(),
      dispatchedNodes: new Set(),
      nodeToAttempt: new Map(),
      nodeToPlugin: new Map(),
      clarifyWaiters: new Map(),
    };
    this.graphs.set(graph.graph_id, state);
    this.emitAudit('DAG', callerPluginId, graph.graph_id, `Started TaskGraph (${graph.nodes.length} nodes)`);
    this.scheduleReadyNodes(state);
  }

  private scheduleReadyNodes(state: GraphRunState): void {
    const edges = state.graph.edges ?? [];
    for (const node of state.graph.nodes) {
      if (state.dispatchedNodes.has(node.node_id)) continue;
      const deps = edges.filter((e) => e.to_node === node.node_id);
      const allDepsDone = deps.every((d) => state.completedOutputs.has(d.from_node));
      if (!allDepsDone) continue;

      const candidate = this.resolveNodeCandidate(node);
      if (!candidate) continue;

      state.dispatchedNodes.add(node.node_id);
      state.nodeToPlugin.set(node.node_id, candidate.plugin_id);

      const attemptId = `att_${node.node_id}_${crypto.randomBytes(4).toString('hex')}`;
      const turnId = `turn_${attemptId}`;
      state.nodeToAttempt.set(node.node_id, attemptId);

      // Assemble scoped ContextSlices from upstream DependencyEdges + static_inputs
      const inputs: ContextSlice[] = [...(node.static_inputs ?? [])];
      for (const dep of deps) {
        const ref = state.completedOutputs.get(dep.from_node);
        if (ref) {
          inputs.push({ artifact: ref, selector: dep.selector || '', role: dep.role || dep.from_node });
        }
      }

      // Auto-inject clean Canonical memories (min_integrity >= AGENT_INFERRED)
      const ns = state.graph.namespace || 'global';
      const memories = this.memory.queryMemory({
        namespace: ns,
        ftsQuery: node.instruction,
        tiers: [MemoryTier.CANONICAL],
        minIntegrity: IntegrityLevel.AGENT_INFERRED,
        limit: 5,
      });

      const callerTurn = this.security.getOrCreateTurn(state.caller_turn_id, state.caller_plugin_id);
      const inheritedIntegrity = RankToIntegrity[callerTurn.integrity_rank] ?? IntegrityLevel.AGENT_INFERRED;
      this.security.getOrCreateTurn(turnId, candidate.plugin_id, inheritedIntegrity, callerTurn.conf_mask);

      const intentFp = computeIntentFingerprint(node.instruction, inputs);
      const dispatch: TaskDispatch = {
        seq_no: 0,
        graph_id: state.graph.graph_id,
        node_id: node.node_id,
        attempt_id: attemptId,
        turn_id: turnId,
        pillar: node.pillar,
        instruction: node.instruction,
        namespace: ns,
        inputs,
        memories,
        call_stack: [{ plugin_id: candidate.plugin_id, pillar: node.pillar, intent_fingerprint: intentFp }],
        inherited_integrity: inheritedIntegrity,
        inherited_conf_mask: callerTurn.conf_mask,
        remaining_hops: state.graph.max_hops || 4,
        remaining_clarify_rounds: 2,
        deadline_unix_ms: state.graph.deadline_unix_ms || Date.now() + 120_000,
        target_tool_id: node.target_tool_id || 'mesh.read_only',
      };

      this.attemptToMeta.set(attemptId, {
        graphId: state.graph.graph_id,
        nodeId: node.node_id,
        pluginId: candidate.plugin_id,
        pillar: node.pillar,
      });
      this.broker.registerAttempt({
        attempt_id: attemptId,
        graph_id: state.graph.graph_id,
        node_id: node.node_id,
        plugin_id: candidate.plugin_id,
        pillar: node.pillar,
        turn_id: turnId,
        slot_held: true,
        remaining_clarify_rounds: 2,
        started_at_ms: Date.now(),
      });
      this.router.incrementInflight(candidate.plugin_id);

      const { seqNo } = this.leaseWal.enqueueOutbound(
        candidate.plugin_id,
        `dispatch:${attemptId}`,
        'dispatch',
        dispatch as unknown as Record<string, unknown>,
      );
      dispatch.seq_no = seqNo;

      this.emitAudit('ROUTER', candidate.plugin_id, state.graph.graph_id, `Dispatched node '${node.node_id}' (${node.pillar}) -> ${candidate.plugin_id}`, {
        utility_score: candidate.utility_score,
        online: candidate.online,
      });

      if (this.activeStreams.has(candidate.plugin_id)) {
        this.flushPendingWal(candidate.plugin_id);
      } else if (this.onWakePlugin) {
        this.onWakePlugin(candidate.plugin_id, seqNo, dispatch);
      }
    }
  }

  private handleTaskYield(pluginId: string, yld: any): void {
    const attempt = this.broker.getAttempt(yld.attempt_id);
    if (!attempt) return;
    const state = this.graphs.get(attempt.graph_id);
    if (!state) return;

    if (yld.slot_released && attempt.slot_held) {
      attempt.slot_held = false;
      this.router.decrementInflight(pluginId);
    }

    if (yld.clarify) {
      const q = yld.clarify;
      let targetPluginId = q.target_plugin_id || '';
      if (!targetPluginId && q.target_node_id && state.nodeToPlugin.has(q.target_node_id)) {
        targetPluginId = state.nodeToPlugin.get(q.target_node_id)!;
      }
      if (!targetPluginId && q.target_pillar) {
        const cand = this.router.selectBest({
          pillar: q.target_pillar,
          depth: 1,
          excludePlugins: new Set([pluginId]),
          allowOffline: true,
        });
        targetPluginId = cand?.plugin_id ?? '';
      }

      if (!targetPluginId) return;

      // Global Wait-For Graph deadlock check for non-yielding plugins
      if (!yld.slot_released) {
        if (this.broker.wouldCauseDeadlock(pluginId, targetPluginId)) {
          this.emitAudit('DAG', pluginId, attempt.graph_id, `DEADLOCK_PREVENTED: blocked cyclic wait ${pluginId} -> ${targetPluginId}`);
          const s = this.activeStreams.get(pluginId);
          s?.call.write({
            lease_epoch: s.lease_epoch,
            error: {
              code: 'DEADLOCK_PREVENTED',
              message: `Wait-For Graph cycle detected between ${pluginId} and ${targetPluginId}`,
              attempt_id: attempt.attempt_id,
            },
          });
          return;
        }
        attempt.waiting_on_plugin = targetPluginId;
        this.broker.addWaitEdge(pluginId, targetPluginId);
      }

      const clarifyAttemptId = `clr_${crypto.randomBytes(4).toString('hex')}`;
      state.clarifyWaiters.set(clarifyAttemptId, {
        parentAttemptId: attempt.attempt_id,
        parentPluginId: pluginId,
        continuationRef: yld.continuation_state,
      });

      this.attemptToMeta.set(clarifyAttemptId, {
        graphId: attempt.graph_id,
        nodeId: `clarify:${attempt.node_id}`,
        pluginId: targetPluginId,
        pillar: q.target_pillar || attempt.pillar,
        isClarification: true,
      });

      const dispatch: TaskDispatch = {
        seq_no: 0,
        graph_id: attempt.graph_id,
        node_id: `clarify:${attempt.node_id}`,
        attempt_id: clarifyAttemptId,
        turn_id: `turn_${clarifyAttemptId}`,
        pillar: q.target_pillar || attempt.pillar,
        instruction: `[CLARIFICATION from ${pluginId}]: ${q.question}`,
        namespace: state.graph.namespace || 'global',
        inputs: [],
        memories: [],
        call_stack: [],
        inherited_integrity: IntegrityLevel.AGENT_INFERRED,
        inherited_conf_mask: 0,
        remaining_hops: 2,
        remaining_clarify_rounds: Math.max(0, attempt.remaining_clarify_rounds - 1),
        deadline_unix_ms: Date.now() + 60_000,
        target_tool_id: 'mesh.read_only',
      };

      this.leaseWal.enqueueOutbound(
        targetPluginId,
        `clarify:${clarifyAttemptId}`,
        'dispatch',
        dispatch as unknown as Record<string, unknown>,
      );
      this.emitAudit('DAG', pluginId, attempt.graph_id, `TaskYield (${yld.slot_released ? 'slot released' : 'blocking'}): ${pluginId} -> ${targetPluginId}: "${q.question}"`);
      this.flushPendingWal(targetPluginId);
    }
  }

  private handleTaskComplete(pluginId: string, done: any): void {
    const meta = this.attemptToMeta.get(done.attempt_id);
    if (!meta) return;

    const finishedAttempt = this.broker.completeAttempt(done.attempt_id);
    if (finishedAttempt?.slot_held) {
      this.router.decrementInflight(pluginId);
    }

    const state = this.graphs.get(meta.graphId);
    if (!state) return;

    // If this was a bidirectional clarification sub-attempt, resume the suspended caller!
    if (meta.isClarification) {
      const waiter = state.clarifyWaiters.get(done.attempt_id);
      if (waiter) {
        state.clarifyWaiters.delete(done.attempt_id);
        const parentAttempt = this.broker.getAttempt(waiter.parentAttemptId);
        if (parentAttempt) {
          if (parentAttempt.waiting_on_plugin) {
            this.broker.removeWaitEdge(parentAttempt.plugin_id, parentAttempt.waiting_on_plugin);
            parentAttempt.waiting_on_plugin = undefined;
          }
          if (!parentAttempt.slot_held) {
            parentAttempt.slot_held = true;
            this.router.incrementInflight(waiter.parentPluginId);
          }
        }

        const resumePayload = {
          seq_no: 0,
          attempt_id: waiter.parentAttemptId,
          continuation_state: waiter.continuationRef,
          resolved_inputs: done.output ? [{ artifact: done.output, role: 'clarification_answer', selector: '' }] : [],
          remaining_clarify_rounds: Math.max(0, (parentAttempt?.remaining_clarify_rounds ?? 1) - 1),
          deadline_unix_ms: Date.now() + 60_000,
        };
        this.leaseWal.enqueueOutbound(
          waiter.parentPluginId,
          `resume:${waiter.parentAttemptId}:${done.attempt_id}`,
          'resume',
          resumePayload,
        );
        this.emitAudit('DAG', pluginId, meta.graphId, `TaskResume: delivered clarification answer from ${pluginId} -> ${waiter.parentPluginId}`);
        this.flushPendingWal(waiter.parentPluginId);
      }
      return;
    }

    this.router.recordOutcome(
      pluginId,
      meta.pillar,
      done.outcome || OutcomeCode.SUCCEEDED,
      done.compute_ms || 100,
    );

    if (done.outcome === OutcomeCode.SUCCEEDED || done.outcome === OutcomeCode.PARTIAL) {
      if (done.output) {
        state.completedOutputs.set(meta.nodeId, done.output);
      }
      this.emitAudit('DAG', pluginId, meta.graphId, `Node '${meta.nodeId}' completed (${done.outcome}) by ${pluginId}`);
      this.scheduleReadyNodes(state);
    } else {
      this.emitAudit('ROUTER', pluginId, meta.graphId, `Node '${meta.nodeId}' failed (${done.outcome}) on ${pluginId}; attempting failover`);
      // Automatic failover to next ranked candidate excluding failed plugin
      const node = state.graph.nodes.find((n) => n.node_id === meta.nodeId);
      if (node) {
        const fallback = this.resolveNodeCandidate(node, new Set([pluginId]));
        if (fallback) {
          state.dispatchedNodes.delete(node.node_id);
          node.explicit_plugin_id = fallback.plugin_id;
          this.scheduleReadyNodes(state);
        }
      }
    }
  }

  private handleReportArtifactFeedback(call: any, cb: any): void {
    const req = call.request;
    const meta = this.attemptToMeta.get(req.producer_attempt_id);
    if (!meta) {
      return cb({ code: grpc.status.NOT_FOUND, message: `Unknown producer_attempt_id '${req.producer_attempt_id}'` });
    }
    this.router.recordConsumerFeedback(meta.pluginId, meta.pillar, Boolean(req.accepted));
    this.emitAudit(
      'ROUTER',
      req.reporter_plugin_id || 'consumer',
      meta.graphId,
      `ArtifactFeedback (${req.accepted ? 'ACK' : 'NACK'}) for ${meta.pluginId}/${meta.pillar}: ${req.reason}`,
    );
    cb(null, { ok: true, message: 'Feedback applied to Beta posterior' });
  }

  private handleUploadArtifact(call: grpc.ServerReadableStream<any, any>, cb: any): void {
    const chunks: Buffer[] = [];
    let mimeType = 'application/octet-stream';
    let synopsis = '';
    let expectedSha = '';

    call.on('data', (chunk: any) => {
      if (chunk.mime_type) mimeType = chunk.mime_type;
      if (chunk.synopsis) synopsis = chunk.synopsis;
      if (chunk.sha256_hex) expectedSha = chunk.sha256_hex;
      if (chunk.data) chunks.push(Buffer.isBuffer(chunk.data) ? chunk.data : Buffer.from(chunk.data));
    });

    call.on('end', () => {
      try {
        const ref = this.cas.put({
          data: Buffer.concat(chunks),
          mimeType,
          synopsis,
          expectedSha256: expectedSha || undefined,
        });
        cb(null, ref);
      } catch (err: any) {
        cb({ code: grpc.status.INVALID_ARGUMENT, message: err.message });
      }
    });
  }

  private handleDownloadArtifact(call: grpc.ServerWritableStream<any, any>): void {
    try {
      const req = call.request;
      const buf = this.cas.get(req.sha256_hex, req.selector || undefined);
      let offset = Number(req.offset || 0);
      while (offset < buf.length) {
        const end = Math.min(buf.length, offset + WireLimits.MAX_DATA_CHUNK_BYTES);
        call.write({
          sha256_hex: req.sha256_hex,
          offset,
          data: buf.subarray(offset, end),
        });
        offset = end;
      }
      call.end();
    } catch (err: any) {
      call.emit('error', { code: grpc.status.NOT_FOUND, message: err.message });
    }
  }

  private handlePutMemory(call: any, cb: any): void {
    const req = call.request;
    try {
      const ns = req.canonical?.namespace || 'global';
      if (req.plugin_id && this.security.pluginNamespaces.has(req.plugin_id)) {
        this.security.assertNamespaceAllowed(req.plugin_id, ns);
      }
      const { cleanText, redactedCount } = scrubSecrets(req.value_text || '');
      const prov = this.security.computeWriteProvenance(
        req.turn_id || `turn_${req.plugin_id}`,
        req.plugin_id || 'anonymous',
        req.declared_integrity || IntegrityLevel.AGENT_INFERRED,
        req.conf_mask || 0,
      );

      const res = this.memory.putMemory({
        pluginId: req.plugin_id || 'anonymous',
        turnId: req.turn_id || `turn_${req.plugin_id}`,
        idempotencyKey: req.idempotency_key,
        tier: req.tier || MemoryTier.CANONICAL,
        slotId: req.slot_id,
        canonical: req.canonical,
        valueText: cleanText,
        expectedSlotRevision: req.expected_slot_revision || 0,
        effectiveIntegrity: prov.integrity,
        effectiveConfMask: prov.confMask,
        causalDepth: req.causal_depth || 0,
        isBackgroundTrigger: Boolean(req.is_background_trigger),
        parentMemoryIds: prov.parentMemoryIds,
        sourceUri: req.source_uri,
        ttlSec: req.ttl_sec,
      });

      this.emitAudit(
        'MEMORY',
        req.plugin_id || 'anonymous',
        '',
        `PutMemory(${res.record.tier}, status=${res.record.status}, conflicts=${res.conflicts.length}, dlp=${redactedCount})`,
      );

      cb(null, {
        record: res.record,
        deduplicated: res.deduplicated,
        conflicts: res.conflicts,
        dlp_redactions: redactedCount,
      });
    } catch (err: any) {
      cb({ code: err.grpcCode ?? grpc.status.INVALID_ARGUMENT, message: err.message });
    }
  }

  private handleQueryMemory(call: any, cb: any): void {
    const req = call.request;
    try {
      const ns = req.namespace || 'global';
      if (req.plugin_id && this.security.pluginNamespaces.has(req.plugin_id)) {
        this.security.assertNamespaceAllowed(req.plugin_id, ns);
      }
      const records = this.memory.queryMemory({
        namespace: ns,
        ftsQuery: req.fts_query,
        tiers: req.tiers && req.tiers.length > 0 ? req.tiers : [MemoryTier.CANONICAL],
        scratchGraphId: req.scratch_graph_id,
        minIntegrity: req.min_integrity || undefined,
        includeSuperseded: Boolean(req.include_superseded),
        limit: req.limit || 10,
      });

      const turnCtx = this.security.applyMemoryReadTaint(
        req.turn_id || `turn_${req.plugin_id}`,
        req.plugin_id || 'anonymous',
        records,
      );

      cb(null, {
        records,
        resulting_turn_integrity: RankToIntegrity[turnCtx.integrity_rank] ?? IntegrityLevel.UNTRUSTED_EXTERNAL,
        resulting_turn_conf_mask: turnCtx.conf_mask,
      });
    } catch (err: any) {
      cb({ code: err.grpcCode ?? grpc.status.INVALID_ARGUMENT, message: err.message });
    }
  }

  private handleLinkMemory(call: any, cb: any): void {
    const req = call.request;
    try {
      this.memory.linkMemory(req.from_memory_id, req.to_memory_id, req.relation, req.plugin_id || 'anonymous');
      cb(null, { ok: true, message: 'Memory link recorded' });
    } catch (err: any) {
      cb({ code: grpc.status.INVALID_ARGUMENT, message: err.message });
    }
  }

  private handleInspectRoutes(call: any, cb: any): void {
    const req = call.request;
    const candidates = this.router.rankCandidates({
      pillar: req.pillar,
      reqFeatures: req.req_features,
      optFeatures: req.opt_features,
      allowOffline: true,
    });
    cb(null, { candidates });
  }

  private handleGrantStepUpApproval(call: any, cb: any): void {
    const req = call.request;
    try {
      const sig = Buffer.isBuffer(req.ed25519_signature)
        ? req.ed25519_signature
        : Buffer.from(req.ed25519_signature || []);
      const ticket = this.security.resolveTicket(req.ticket_id, Boolean(req.approved), sig);
      const pending = this.pendingApprovalGraphs.get(req.ticket_id);
      this.pendingApprovalGraphs.delete(req.ticket_id);

      this.emitAudit(
        'APPROVAL',
        'human-approver',
        ticket.graph_id,
        `Step-Up Ticket ${ticket.ticket_id} ${ticket.approved ? 'APPROVED (Ed25519 verified)' : 'REJECTED'}: ${req.note || ''}`,
      );

      if (ticket.approved && pending) {
        this.startGraphExecution(pending.graph, pending.req.caller_plugin_id || 'user-cli', ticket.turn_id);
      }

      cb(null, { ok: true, message: ticket.approved ? 'Approved and resumed graph' : 'Rejected' });
    } catch (err: any) {
      cb({ code: err.grpcCode ?? grpc.status.PERMISSION_DENIED, message: err.message });
    }
  }

  private handleWatchMeshEvents(call: grpc.ServerWritableStream<any, any>): void {
    const filterGraphId = call.request?.graph_id || '';
    const entry = { filterGraphId, call };
    this.watchers.add(entry);

    // Replay recent history so late-joining CLI/mobile dashboards see context immediately
    for (const evt of this.auditHistory.slice(-30)) {
      if (!filterGraphId || evt.graph_id === filterGraphId) {
        call.write(evt);
      }
    }

    const remove = () => this.watchers.delete(entry);
    call.on('cancelled', remove);
    call.on('error', remove);
    call.on('close', remove);
  }
}
