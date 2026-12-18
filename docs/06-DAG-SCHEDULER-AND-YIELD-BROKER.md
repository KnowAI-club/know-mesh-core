# Component 06: Pillar-DAG Scheduler & Park-and-Yield Deadlock Broker (`DeadlockAndYieldBroker`)

- **File:** `packages/core/src/dag-yield-broker.ts`
- **gRPC Operations Powered:** `ControlPlaneService.SubmitTaskGraph`, `ControlPlaneService.AwaitTaskGraph`, `TaskYield`, `TaskResume`, `TaskDispatch`, `TaskCancel`
- **24/7 Cloud Role:** Orchestrates compound multi-pillar requests across 2–6 connected agents with mathematical deadlock freedom and zero wasted concurrency slots during asynchronous cloud-agent clarifications.

---

## 1. Key Algorithms & Data Processing

### 1. Kahn’s Topological DAG Validation (`validateTaskDag`)
- Enforces `1 <= |V| <= 8`, unique `node_id`s, valid single `CapabilityPillar` per node, and zero dependency cycles before any agent is dispatched.

### 2. Multi-Pillar Compound Decomposition (`decomposeCompoundPrompt`)
- Accepts `CompoundPrompt { pillars_mask, prompt, namespace, inputs }` and generates a wired DAG following natural dependency order:
  `MEMORY` $\rightarrow$ `RESEARCH` $\rightarrow$ `CODING` / `TASKS` $\rightarrow$ `CONTENT`.
- Wires `DependencyEdge { from_node, to_node, role }` so downstream agents receive only scoped `ContextSlice` `ArtifactRef`s from their upstream dependencies.

### 3. Park-and-Yield Continuation Broker + Global Wait-For Graph (WFG)
- **Yielding Plugins (`slot_released = true`):** Emits `TaskYield { continuation_state, clarify | subgraph }`, immediately releases its concurrency slot ($n_a \leftarrow n_a - 1$), and receives `TaskResume { continuation_state, resolved_inputs }` once the peer answers—breaking Coffman's Hold-and-Wait condition.
- **Non-Yielding Plugins (`slot_released = false`):** Registers a directed wait edge `holderPlugin -> targetPlugin` in the global Wait-For Graph. Before dispatching any blocking clarification/sub-task, `wouldCauseDeadlock(holder, target)` runs $O(V+E)$ DFS reachability; if a cross-chain cycle would form, the Control Server reroutes or fails fast with `DEADLOCK_PREVENTED`.

### 4. Scoped Re-Entrancy (`hasTupleCycle`)
- Tracks `(plugin_id, pillar, intent_fingerprint)` tuples on `call_stack` instead of bare `plugin_id`s—allowing `Claude[CODING] -> Grok[RESEARCH] -> Claude[MEMORY]` while deterministically blocking identical infinite loops.

### 5. Per-Attempt Deadline Tracking (`ActiveAttempt.deadline_unix_ms`)
- Every registered `ActiveAttempt` stores its absolute `deadline_unix_ms` (refreshed on `TaskResume`), enabling the Control Plane's 1-second watchdog timer to detect stalled attempts holding a worker slot (`slot_held === true && now > deadline_unix_ms`), emit `TaskCancel`, penalize the plugin with `OUTCOME_DEADLINE_EXCEEDED`, and trigger automatic failover.

### 6. Dynamic `TaskYield.subgraph` Fork-Join
- Plugins may yield a validated child `TaskGraph` (`yld.subgraph`) to dynamically fork sub-tasks across the mesh. The Control Plane executes the child DAG and automatically resumes the suspended parent attempt via `TaskResume` with all child `NodeOutputEntry` artifacts projected as `ContextSlice[]` (`role: 'subgraph:<node_id>'`).
