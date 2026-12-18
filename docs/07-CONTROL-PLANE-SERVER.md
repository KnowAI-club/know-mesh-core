# Component 07: Unified Pure-gRPC Control Plane Server (`ControlPlaneServer`)

- **File:** `packages/core/src/server.ts`
- **Public Entrypoint:** `packages/core/src/index.ts` (`@let-them-talk/core`)
- **24/7 Cloud Role:** Headless, always-on pure-gRPC server that binds **both** TCP/mTLS (`0.0.0.0:50051` for distributed multi-container 24/7 clouds) and Unix Domain Sockets (`unix:///tmp/know-mesh/control.sock` for single-VPS deployments). Zero REST endpoints exist in this process.

---

## 1. Bound gRPC Services & Runtime Parameters

| Service | RPCs | Transport Enforcement |
| :--- | :--- | :--- |
| `pam.v1.ControlPlaneService` | `Handshake`, `OpenControlStream`, `SubmitTaskGraph`, `AwaitTaskGraph`, `ReportArtifactFeedback` | `64 KiB` soft/hard frame guard on `OpenControlStream`; `25s` `DATA` heartbeats; `15m` `StreamRotateDrain`; `min_ping_interval_without_data_ms = 20000` (prevents `ENHANCE_YOUR_CALM`). |
| `pam.v1.ArtifactCasService` | `UploadArtifact`, `DownloadArtifact` | `128 KiB` max gRPC message length (`64 KiB` data chunks + headers). |
| `pam.v1.MemoryGovernanceService` | `PutMemory`, `QueryMemory`, `LinkMemory`, `ResolveMemoryConflict`, `InspectRoutes`, `ListApprovalTickets`, `GrantStepUpApproval`, `WatchMeshEvents` | Real-time audit ring-buffer (last `500` events; replays last `30` events to new `WatchMeshEvents` subscribers). |

---

## 2. End-to-End Request Processing Pipeline (`SubmitTaskGraph` $\rightarrow$ `TaskComplete`)

1. **Ingress & Validation:** Accepts `TaskGraph` or decomposes `CompoundPrompt` via `decomposeCompoundPrompt`, then validates acyclicity (`validateTaskDag`).
2. **DLP & Zero-Trust DIFC Gate:** Scrubs secrets from every node instruction (`scrubSecrets`), then checks server-owned `ServerToolPolicy` (`evaluateSinkExecution`):
   - Confidentiality violation $\rightarrow$ immediate gRPC `PERMISSION_DENIED`.
   - Insufficient Biba integrity on `EXTERNAL_MUTATION` / `PRIVILEGED_EXEC` $\rightarrow$ persists ticket + paused `{ req, graph }` in SQLite `approval_tickets` (and `pendingApprovalGraphs`), emits `APPROVAL` audit event with full `taint_lineage[]`, and returns `approval_ticket_id`. Mission Control UI / CLI can list tickets (`ListApprovalTickets`) and approve/resume via `GrantStepUpApproval` or `resumeApprovalFromAdmin(ticketId, approved, note)`.
3. **Bandit Dispatch & Durable Outbox:** For every DAG node whose upstream `DependencyEdge`s are satisfied:
   - Selects top candidate via `BanditUtilityRouter.selectBest` (with `fallbacks[]` support).
   - Auto-injects clean `TIER_CANONICAL` memories (`min_integrity >= AGENT_INFERRED`) + upstream `ContextSlice` `ArtifactRef`s.
   - Persists dispatch into SQLite `outbound_wal`. If the target plugin is live, pushes immediately; if sleeping/offline, fires `onWakePlugin(pluginId, seqNo, dispatch)` and replays automatically on reconnect.
4. **Bidirectional `TaskYield` $\leftrightarrow$ `TaskResume` (Clarification & Dynamic Subgraph Fork-Join):** Handles mid-task clarification queries (`yld.clarify`) and dynamic child DAG forks (`yld.subgraph`) with slot release (or Global Wait-For Graph deadlock checking for non-yielding plugins). When a child subgraph finalizes via `checkAndFinalizeGraph`, all child `nodeOutputs` are delivered back to the parent attempt as `ContextSlice[]` in `TaskResume`.
5. **Completion, `AwaitTaskGraph`, & 1s Deadline Watchdog Failover:** On `TaskComplete`, updates Bandit Beta posterior & EWMA latency, records terminal `NodeOutputEntry`, unlocks downstream DAG nodes, and finalizes the graph (waking all `AwaitTaskGraph` waiters). A 1-second `unref()`ed watchdog timer (`cleared` in `stop()`) cancels any active slot-holding attempt past `deadline_unix_ms`, records `OUTCOME_DEADLINE_EXCEEDED`, and automatically fails over to the next ranked healthy plugin (or marks the node `FAILED` if none remain).
