# Component 08: Zero-Hardcoding Runtime Settings & Pluggable Routing Protocols (`RuntimeSettingsStore`)

- **File:** `packages/core/src/settings-store.ts`
- **gRPC Endpoints Served:**
  - `MemoryGovernanceService.GetRuntimeSettings`
  - `MemoryGovernanceService.UpdateRuntimeSettings`
  - `MemoryGovernanceService.ResetRuntimeSettings`
- **UI Endpoints:** `GET /settings`, `PUT /settings`, `POST /settings/reset` on Mission Control UI (`:8080`).
- **24/7 Cloud Role:** Eliminates all hardcoded routing algorithms, SLAs, weights, thresholds, aliases, and security policies. Every setting persists in SQLite (`mesh_settings` table) and hot-reloads into all core subsystems in `<1 ms` with zero server restart.

---

## 1. Supported Live-Swappable Routing Protocols (`settings.routing.protocol`)

| Protocol | Selection Behavior | Best For |
| :--- | :--- | :--- |
| **`BANDIT_UTILITY`** *(default)* | Discounted Beta-Bernoulli quality $\times$ log-saturated feature affinity $\times$ Little's Law queue delay | Self-learning 24/7 production across 2–6 agents with automatic fast-fail black-hole isolation |
| **`STRICT_PRIORITY`** | Strictly routes to the first healthy online plugin listed in `preferred_plugins_by_pillar[pillar]`, failing over deterministically to #2, #3 | Deterministic control when you always want a specific agent for each pillar |
| **`LOWEST_LATENCY`** | Ranks eligible healthy plugins by lowest Little's Law estimated wait $\hat{W}_{a,p}$ (`1 / (1 + estWaitMs / SLA)`) | Real-time interactive sessions prioritizing response speed |
| **`ROUND_ROBIN`** | Rotates dispatches evenly across all healthy online plugins capable of the pillar | Spreading quota usage fairly across multiple subscriptions |
| **`STICKY_AFFINITY`** | Consistently hashes `(namespace, pillar)` to the same healthy specialist plugin | Project/workspace continuity so the same agent handles repeated tasks in a namespace |

---

## 2. Configurable Subsystems (Zero Hardcoded Limits)
- **`routing`**: `protocol`, `forgetting_gamma`, `feature_affinity_factor`, `offline_utility_multiplier`, `saturated_utility_multiplier`, `allow_offline_wal_queueing`, `circuit_breaker_failure_threshold`, `circuit_breaker_cooldowns_ms`, `pillar_sla_ms`, `preferred_plugins_by_pillar`, `disabled_plugins`, `plugin_overrides` (`enabled`, `max_concurrency`, `weight_overrides`, `allowed_namespaces`, `source_integrity_ceiling`, `wake_url`).
- **`dag`**: `max_dag_nodes`, `default_max_hops`, `default_clarify_rounds`, `default_deadline_ms`, `watchdog_interval_ms`, `default_fallbacks`, `pillar_default_tools`.
- **`memory`**: `simhash_hamming_threshold`, `token_overlap_threshold`, `max_scratch_ttl_sec`, `default_scratch_ttl_sec`, `max_canonical_chars`, `max_causal_depth`, `max_query_limit`, `canonical_min_integrity`, `slot_aliases`, `blocked_injection_phrases`.
- **`security`**: `dlp_enabled`, `custom_dlp_patterns`, `default_allowed_namespaces`, `tool_policies[]`.
- **`transport`**: `max_control_frame_bytes`, `max_data_chunk_bytes`, `inline_cas_max_bytes`, `max_synopsis_tokens`, `heartbeat_interval_sec`, `stream_rotate_after_sec`, `default_receive_credits`, `audit_history_limit`.
