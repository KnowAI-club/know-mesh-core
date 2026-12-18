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

## 2. Routing Utility Formula & Data Processing Pipeline

1. **Hard Admission Filter:** Excludes plugins missing any `req_features` bitmask bit, plugins in `excludePlugins`, or plugins with an open circuit breaker.
2. **Discounted Beta-Bernoulli Quality Posterior ($\tilde{Q}_{a,p}$):**
   - Seeded from `prior_weight` $w$: $\alpha_0 = 4w$, $\beta_0 = 4(1 - w)$.
   - On every outcome (`SUCCEEDED = 1.0`, `PARTIAL = 0.5`, `REFUSED / RATE_LIMITED / SCHEMA_INVALID / DEADLINE = 0.0`) or consumer NACK:
     $$\alpha \leftarrow 0.97\alpha + r, \qquad \beta \leftarrow 0.97\beta + (1 - r)$$
3. **Log-Saturated Feature Affinity ($\Phi$):**
   $$\Phi(a, \tau) = 1 + 0.12 \ln(1 + \text{popcount}(F_a \ \& \ F_{\text{opt}}))$$
4. **Little’s Law Queueing Delay ($\hat{W}$):**
   $$\hat{W}_{a,p} = \frac{n_a + 1}{C_a} \cdot \widehat{L}_{a,p}, \qquad U = \frac{\alpha}{\alpha + \beta} \cdot \Phi \cdot \frac{1}{1 + \hat{W}_{a,p} / T_{\text{SLA}}(p)}$$
5. **3-Strike Exponential Circuit Breaker:** Immediate open on `OUTCOME_RATE_LIMITED` or after 3 consecutive `r = 0` outcomes (`15s` $\rightarrow$ `60s` $\rightarrow$ `300s` cooldown), automatically failing over to the #2 ranked plugin.
6. **Leaf-Slot Reservation:** Non-yielding plugins with $C_a \ge 2$ reserve $\ge 1$ slot exclusively for `depth >= 1` leaf/clarification resolutions.
