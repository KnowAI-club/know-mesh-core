# Component 05: Empirical Bandit Utility Router (`BanditUtilityRouter`)

- **File:** `packages/core/src/bandit-router.ts`
- **gRPC Endpoints Served:** `MemoryGovernanceService.InspectRoutes`, `ControlPlaneService.ReportArtifactFeedback`, internal scheduler routing for `SubmitTaskGraph`
- **24/7 Cloud Role:** Automatically selects the highest-utility specialist agent across all 5 capability pillars (`RESEARCH`, `CONTENT`, `MEMORY`, `TASKS`, `CODING`), works seamlessly whether a user connects 2 plugins or all 6, and defeats the **Fast-Fail Black-Hole Paradox** when a cloud agent degrades overnight.

---

## 1. Endpoints & API Data

| Endpoint / Method | Input | Output |
| :--- | :--- | :--- |
| `MemoryGovernanceService.InspectRoutes` | `InspectRoutesRequest { pillar, req_features, opt_features }` | `InspectRoutesResponse { candidates[] }` (`plugin_id`, `utility_score`, `beta_quality_mean`, `estimated_wait_ms`, `circuit_open`, `online`, `inflight`, `max_concurrency`) |
| `ControlPlaneService.ReportArtifactFeedback` | `ArtifactFeedbackRequest { sha256_hex, producer_attempt_id, reporter_plugin_id, accepted, reason }` | `Ack` — back-propagates `accepted = false` to `recordConsumerFeedback(...)` |

---

## 2. Selectable Routing Protocols & Data Processing Pipeline

The router reads `MeshRuntimeSettings.routing` on every scheduling decision via `getSettings()` so operators can hot-swap protocols from Mission Control UI Settings or gRPC `UpdateRuntimeSettings` without restarting:

| Protocol (`routing.protocol`) | Selection Behavior |
| :--- | :--- |
| `BANDIT_UTILITY` *(default)* | Discounted Beta-Bernoulli quality posterior $\times$ log-saturated feature affinity $\times$ Little's Law queueing delay against configurable `pillar_sla_ms`. |
| `STRICT_PRIORITY` | Deterministic ordered preference per pillar from `routing.preferred_plugins_by_pillar[pillar]`, falling back to registered order. |
| `LOWEST_LATENCY` | Selects the eligible plugin with the lowest EWMA latency / Little's Law estimated wait time. |
| `ROUND_ROBIN` | Cycles deterministically across eligible plugins per pillar using an atomic per-pillar cursor. |
| `STICKY_AFFINITY` | Pins each pillar to the last healthy plugin that succeeded until it goes offline, saturates, or trips its circuit breaker. |

### Pipeline Stages
1. **Hard Admission Filter:** Excludes plugins in `routing.disabled_plugins`, plugins with `plugin_overrides[id].enabled === false`, plugins missing any `req_features` bitmask bit, plugins in `excludePlugins`, or plugins with an open circuit breaker.
2. **Discounted Beta-Bernoulli Quality Posterior ($\tilde{Q}_{a,p}$):**
   - Seeded from `plugin_overrides[id].weight_overrides[pillar] ?? prior_weight` $w$: $\alpha_0 = 4w$, $\beta_0 = 4(1 - w)$.
   - On every outcome (`SUCCEEDED = 1.0`, `PARTIAL = 0.5`, `REFUSED / RATE_LIMITED / SCHEMA_INVALID / DEADLINE = 0.0`) or consumer NACK, using configurable `forgetting_gamma` $\gamma$ (default `0.97`):
     $$\alpha \leftarrow \gamma\alpha + r, \qquad \beta \leftarrow \gamma\beta + (1 - r)$$
3. **Log-Saturated Feature Affinity ($\Phi$):**
   $$\Phi(a, \tau) = 1 + k_f \ln(1 + \text{popcount}(F_a \ \& \ F_{\text{opt}}))$$
   where $k_f$ is `routing.feature_affinity_factor` (default `0.12`).
4. **Little’s Law Queueing Delay ($\hat{W}$):**
   $$\hat{W}_{a,p} = \frac{n_a + 1}{C_a} \cdot \widehat{L}_{a,p}, \qquad U = \frac{\alpha}{\alpha + \beta} \cdot \Phi \cdot \frac{1}{1 + \hat{W}_{a,p} / T_{\text{SLA}}(p)}$$
5. **Configurable Exponential Circuit Breaker:** Immediate open on `OUTCOME_RATE_LIMITED` or after `circuit_breaker_failure_threshold` (default `3`) consecutive `r = 0` outcomes using `circuit_breaker_cooldowns_ms` (default `[15000, 60000, 300000]`), automatically failing over to the #2 ranked plugin.
6. **Leaf-Slot Reservation:** Non-yielding plugins with effective $C_a \ge 2$ reserve $\ge 1$ slot exclusively for `depth >= 1` leaf/clarification resolutions.

See [08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md](./08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md) for the full live-settings schema and gRPC RPCs.
