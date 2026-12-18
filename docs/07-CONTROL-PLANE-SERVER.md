# Component 07: Unified Pure-gRPC Control Plane Server (`ControlPlaneServer`)

- **File:** `packages/core/src/server.ts`
- **Public Entrypoint:** `packages/core/src/index.ts` (`@know-mesh/core`)
- **24/7 Cloud Role:** Headless, always-on pure-gRPC server that binds **both** TCP/mTLS (`0.0.0.0:50051` for distributed multi-container 24/7 clouds) and Unix Domain Sockets (`unix:///tmp/know-mesh/control.sock` for single-VPS deployments). Zero REST endpoints exist in this process.

---

## 1. Bound gRPC Services & Runtime Parameters

| Service | RPCs | Transport Enforcement |
| :--- | :--- | :--- |
| `pam.v1.ControlPlaneService` | `Handshake`, `OpenControlStream`, `SubmitTaskGraph`, `ReportArtifactFeedback` | `64 KiB` soft/hard frame guard on `OpenControlStream`; `25s` `DATA` heartbeats; `15m` `StreamRotateDrain`; `min_ping_interval_without_data_ms = 20000` (prevents `ENHANCE_YOUR_CALM`). |
| `pam.v1.ArtifactCasService` | `UploadArtifact`, `DownloadArtifact` | `128 KiB` max gRPC message length (`64 KiB` data chunks + headers). |
| `pam.v1.MemoryGovernanceService` | `PutMemory`, `QueryMemory`, `LinkMemory`, `InspectRoutes`, `GrantStepUpApproval`, `WatchMeshEvents` | Real-time audit ring-buffer (last `500` events; replays last `30` events to new `WatchMeshEvents` subscribers). |

---

## 2. End-to-End Request Processing Pipeline (`SubmitTaskGraph` $\rightarrow$ `TaskComplete`)

1. **Ingress & Validation:** Accepts `TaskGraph` or decomposes `CompoundPrompt` via `decomposeCompoundPrompt`, then validates acyclicity (`validateTaskDag`).
2. **DLP & Zero-Trust DIFC Gate:** Scrubs secrets from every node instruction (`scrubSecrets`), then checks server-owned `ServerToolPolicy` (`evaluateSinkExecution`):
   - Confidentiality violation $\rightarrow$ immediate gRPC `PERMISSION_DENIED`.
   - Insufficient Biba integrity on `EXTERNAL_MUTATION` / `PRIVILEGED_EXEC` $\rightarrow$ stores graph in `pendingApprovalGraphs`, emits `APPROVAL` audit event with full `taint_lineage[]`, and returns `approval_ticket_id`.
3. **Bandit Dispatch & Durable Outbox:** For every DAG node whose upstream `DependencyEdge`s are satisfied:
   - Selects top candidate via `BanditUtilityRouter.selectBest` (with `fallbacks[]` support).
   - Auto-injects clean `TIER_CANONICAL` memories (`min_integrity >= AGENT_INFERRED`) + upstream `ContextSlice` `ArtifactRef`s.
   - Persists dispatch into SQLite `outbound_wal`. If the target plugin is live, pushes immediately; if sleeping/offline, fires `onWakePlugin(pluginId, seqNo, dispatch)` and replays automatically on reconnect.
4. **Bidirectional `TaskYield` $\leftrightarrow$ `TaskResume`:** Handles mid-task clarification queries between agents with slot release (or Global Wait-For Graph deadlock checking for non-yielding plugins).
5. **Completion & Automatic Failover:** On `TaskComplete`, updates Bandit Beta posterior & EWMA latency, stores output `ArtifactRef`, unlocks downstream DAG nodes, or automatically fails over to the next ranked plugin if the attempt failed.
