import { OutcomeCode, PillarSlaMs } from '@know-mesh/proto';
import type {
  CapabilityPillarName,
  OutcomeCodeName,
  PillarRegistration,
} from '@know-mesh/proto';

export interface PluginRuntimeEntry {
  plugin_id: string;
  online: boolean;
  supports_yield: boolean;
  max_concurrency: number;
  inflight: number;
  pillars: Map<CapabilityPillarName, PillarRegistration>;
}

interface BanditStats {
  alpha: number;
  beta: number;
  ewmaLatencyMs: number;
  consecutiveFailures: number;
  circuitOpenUntilMs: number;
  cooldownStep: number;
}

export interface ScoredCandidate {
  plugin_id: string;
  utility_score: number;
  beta_quality_mean: number;
  estimated_wait_ms: number;
  circuit_open: boolean;
  online: boolean;
  inflight: number;
  max_concurrency: number;
}

const FORGETTING_GAMMA = 0.97;
const COOLDOWN_STEPS_MS = [15_000, 60_000, 300_000];

function popcount32(n: number): number {
  let x = n >>> 0;
  let c = 0;
  while (x) {
    x &= x - 1;
    c++;
  }
  return c;
}

export class BanditUtilityRouter {
  plugins: Map<string, PluginRuntimeEntry>;
  stats: Map<string, BanditStats>;

  constructor() {
    this.plugins = new Map();
    this.stats = new Map();
  }

  private statKey(pluginId: string, pillar: CapabilityPillarName): string {
    return `${pluginId}::${pillar}`;
  }

  registerPlugin(params: {
    pluginId: string;
    supportsYield: boolean;
    maxConcurrency: number;
    pillars: PillarRegistration[];
  }): void {
    const pillarMap = new Map<CapabilityPillarName, PillarRegistration>();
    for (const p of params.pillars) {
      pillarMap.set(p.pillar, p);
      const key = this.statKey(params.pluginId, p.pillar);
      if (!this.stats.has(key)) {
        const w = Math.min(0.99, Math.max(0.05, p.prior_weight || 0.5));
        this.stats.set(key, {
          alpha: 4 * w,
          beta: 4 * (1 - w),
          ewmaLatencyMs: (PillarSlaMs[p.pillar] ?? 10_000) * 0.35,
          consecutiveFailures: 0,
          circuitOpenUntilMs: 0,
          cooldownStep: 0,
        });
      }
    }

    const existing = this.plugins.get(params.pluginId);
    this.plugins.set(params.pluginId, {
      plugin_id: params.pluginId,
      online: true,
      supports_yield: params.supportsYield,
      max_concurrency: Math.max(1, params.maxConcurrency || 2),
      inflight: existing?.inflight ?? 0,
      pillars: pillarMap,
    });
  }

  setOnline(pluginId: string, online: boolean): void {
    const entry = this.plugins.get(pluginId);
    if (entry) entry.online = online;
  }

  incrementInflight(pluginId: string): void {
    const entry = this.plugins.get(pluginId);
    if (entry) entry.inflight += 1;
  }

  decrementInflight(pluginId: string): void {
    const entry = this.plugins.get(pluginId);
    if (entry && entry.inflight > 0) entry.inflight -= 1;
  }

  /**
   * Updates discounted Beta-Bernoulli quality posterior, EWMA latency,
   * and 3-strike exponential circuit breaker.
   */
  recordOutcome(
    pluginId: string,
    pillar: CapabilityPillarName,
    outcome: OutcomeCodeName,
    computeMs: number,
    nowMs = Date.now(),
  ): void {
    const key = this.statKey(pluginId, pillar);
    const st = this.stats.get(key);
    if (!st) return;

    let reward = 0;
    if (outcome === OutcomeCode.SUCCEEDED) reward = 1.0;
    else if (outcome === OutcomeCode.PARTIAL) reward = 0.5;
    else reward = 0.0;

    st.alpha = FORGETTING_GAMMA * st.alpha + reward;
    st.beta = FORGETTING_GAMMA * st.beta + (1 - reward);

    if (computeMs > 0) {
      st.ewmaLatencyMs = 0.7 * st.ewmaLatencyMs + 0.3 * computeMs;
    }

    if (reward === 0) {
      st.consecutiveFailures += 1;
      if (outcome === OutcomeCode.RATE_LIMITED || st.consecutiveFailures >= 3) {
        const idx = Math.min(st.cooldownStep, COOLDOWN_STEPS_MS.length - 1);
        st.circuitOpenUntilMs = nowMs + COOLDOWN_STEPS_MS[idx];
        st.cooldownStep = Math.min(st.cooldownStep + 1, COOLDOWN_STEPS_MS.length - 1);
      }
    } else {
      st.consecutiveFailures = 0;
      st.cooldownStep = 0;
      st.circuitOpenUntilMs = 0;
    }
  }

  /**
   * Consumer-reported NACK back-propagates r=0 to the producer's (plugin, pillar) posterior
   * so silent hallucinations / fast-fail refusals lose routing priority immediately.
   */
  recordConsumerFeedback(
    producerPluginId: string,
    pillar: CapabilityPillarName,
    accepted: boolean,
    nowMs = Date.now(),
  ): void {
    this.recordOutcome(
      producerPluginId,
      pillar,
      accepted ? OutcomeCode.SUCCEEDED : OutcomeCode.SCHEMA_INVALID,
      0,
      nowMs,
    );
  }

  /**
   * Evaluates and ranks all plugins capable of handling (pillar, reqFeatures, optFeatures).
   */
  rankCandidates(params: {
    pillar: CapabilityPillarName;
    reqFeatures?: number;
    optFeatures?: number;
    depth?: number;
    excludePlugins?: Set<string>;
    allowOffline?: boolean;
    nowMs?: number;
  }): ScoredCandidate[] {
    const now = params.nowMs ?? Date.now();
    const reqMask = (params.reqFeatures ?? 0) >>> 0;
    const optMask = (params.optFeatures ?? 0) >>> 0;
    const depth = params.depth ?? 0;
    const sla = PillarSlaMs[params.pillar] ?? 15_000;
    const out: ScoredCandidate[] = [];

    for (const plugin of this.plugins.values()) {
      if (params.excludePlugins?.has(plugin.plugin_id)) continue;
      const spec = plugin.pillars.get(params.pillar);
      if (!spec) continue;
      if (((spec.supported_features_mask >>> 0) & reqMask) !== reqMask) continue;

      const st = this.stats.get(this.statKey(plugin.plugin_id, params.pillar));
      if (!st) continue;

      const circuitOpen = st.circuitOpenUntilMs > now;
      const qMean = st.alpha / (st.alpha + st.beta);

      // Reserved leaf-slot partitioning for non-yielding plugins:
      // Root tasks (depth === 0) can use at most C_a - 1 slots when C_a >= 2.
      const effectiveCap =
        !plugin.supports_yield && depth === 0 && plugin.max_concurrency >= 2
          ? plugin.max_concurrency - 1
          : plugin.max_concurrency;
      const saturated = plugin.inflight >= effectiveCap;

      // Log-saturated optional feature affinity
      const optMatches = popcount32((spec.supported_features_mask >>> 0) & optMask);
      const phi = 1 + 0.12 * Math.log(1 + optMatches);

      // Little's Law normalized queueing delay
      const estWaitMs = ((plugin.inflight + 1) / Math.max(1, plugin.max_concurrency)) * st.ewmaLatencyMs;
      const delayFactor = 1 / (1 + estWaitMs / sla);

      let utility = qMean * phi * delayFactor;
      if (!plugin.online) utility *= params.allowOffline ? 0.25 : 0;
      if (circuitOpen) utility = 0;
      if (saturated) utility *= 0.15;

      out.push({
        plugin_id: plugin.plugin_id,
        utility_score: Number(utility.toFixed(6)),
        beta_quality_mean: Number(qMean.toFixed(4)),
        estimated_wait_ms: Math.round(estWaitMs),
        circuit_open: circuitOpen,
        online: plugin.online,
        inflight: plugin.inflight,
        max_concurrency: plugin.max_concurrency,
      });
    }

    out.sort((a, b) => b.utility_score - a.utility_score);
    return out;
  }

  selectBest(params: {
    pillar: CapabilityPillarName;
    reqFeatures?: number;
    optFeatures?: number;
    explicitPluginId?: string;
    depth?: number;
    excludePlugins?: Set<string>;
    allowOffline?: boolean;
  }): ScoredCandidate | null {
    if (params.explicitPluginId) {
      const p = this.plugins.get(params.explicitPluginId);
      if (!p) return null;
      const st = this.stats.get(this.statKey(p.plugin_id, params.pillar));
      return {
        plugin_id: p.plugin_id,
        utility_score: p.online ? 1.0 : 0.25,
        beta_quality_mean: st ? st.alpha / (st.alpha + st.beta) : 0.8,
        estimated_wait_ms: st ? Math.round(st.ewmaLatencyMs) : 1000,
        circuit_open: st ? st.circuitOpenUntilMs > Date.now() : false,
        online: p.online,
        inflight: p.inflight,
        max_concurrency: p.max_concurrency,
      };
    }

    const ranked = this.rankCandidates(params);
    const eligible = ranked.filter((c) => !c.circuit_open && (params.allowOffline || c.online));
    return eligible[0] ?? null;
  }
}
