<div align="center">

<img src="./assets/logo.svg" width="80" height="80" alt="@let-them-talk/core" />

# @let-them-talk/core

**24/7 Headless Pure-gRPC Control Plane, Built-In 3-Tier SQLite Shared Memory, DIFC Security & 5-Protocol DAG Router — Zero REST APIs, Zero External Database Dependencies**

[![Release](https://img.shields.io/badge/release-v1.1.0-0F172A?style=flat-square)](https://github.com/KnowAI-club/let-them-talk-core/releases/tag/v1.1.0)
[![License: MIT](https://img.shields.io/badge/license-MIT-2563EB?style=flat-square)](https://github.com/KnowAI-club/let-them-talk/blob/main/LICENSE)
[![Transport](https://img.shields.io/badge/transport-Pure%20gRPC-059669?style=flat-square)](./docs/07-CONTROL-PLANE-SERVER.md)
[![Node.js](https://img.shields.io/badge/node-%3E%3D22.18-339933?style=flat-square)](https://nodejs.org/)
[![Storage](https://img.shields.io/badge/storage-Embedded%20SQLite%20WAL%20%2B%20FTS5-7C3AED?style=flat-square)](./docs/03-SHARED-MEMORY-ENGINE.md)

[Architecture](#architecture-pipeline) · [Subsystems](#subsystem-deep-dive) · [Programmatic Usage](#programmatic-usage) · [Documentation Index](#component-documentation-index) · [Ecosystem](#ecosystem-repositories)

</div>

---

`@let-them-talk/core` is the headless, always-on pure-gRPC control plane powering [**Let Them Talk**](https://github.com/KnowAI-club/let-them-talk). Designed for 24/7 personal and team agent meshes across 2–6+ cloud or local AI agents, it runs on a single Node.js (`>=22.18`) process with **zero external database dependencies** (embedded `node:sqlite` in WAL mode + FTS5 + 64-bit SimHash + SHA-256 Content-Addressed Storage) and **zero REST endpoints**.

---

## Architecture Pipeline

Every task graph, memory mutation, artifact transfer, and bidirectional control frame traverses a deterministic, zero-trust gRPC pipeline inside `ControlPlaneServer`:

```mermaid
flowchart TB
    P["Connected Agent Plugins (TCP/mTLS :50051 or UDS)"] --> H["Handshake & Lease Epoch Fencer (LeaseFenceAndWal)"]
    H --> S["OpenControlStream (64 KiB Frame Guard + Durable SQLite WAL Outbox)"]
    S --> D["Kahn's DAG Scheduler, Compound Decomposer & Yield/Resume Broker + WFG Deadlock Guard"]
    D --> R["5-Protocol Capability Router (BanditUtilityRouter + Little's Law + Circuit Breaker)"]
    D --> M["3-Tier Shared Memory Engine (SCRATCH / EPISODIC / CANONICAL + 64-bit SimHash Quarantine)"]
    D --> C["SHA-256 Chunked CAS Vault (ArtifactCasStore + Line/JSON Slice Projections)"]
    D --> Z["Biba x Bell-LaPadula DIFC Lattice, DLP Scrubber & Ed25519 Step-Up Tickets"]
    R --> S
    M --> Z
    Z --> S
    T["Persistent SQLite Runtime Settings (RuntimeSettingsStore + Live Branding)"] -.-> R
    T -.-> D
    T -.-> M
    T -.-> Z
```

---

## Subsystem Deep Dive

### 1. Content-Addressed Artifact CAS Vault (`ArtifactCasStore`)

Decouples binary and large text payloads (browser screenshots, code diffs, research reports, media assets) from the `64 KiB` gRPC control stream and SQLite WAL outbox. Supports both **remote multi-container 24/7 cloud streaming** (`pam.v1.ArtifactCasService`) and **zero-copy local filesystem commits** when co-located on a single host.

| RPC / API | Mode | Contract & Guarantees |
| :--- | :--- | :--- |
| `ArtifactCasService.UploadArtifact` | gRPC Client Stream | Streams `ArtifactChunk` (`≤ 64 KiB` chunks), verifies SHA-256 digest, writes atomically via `O_EXCL` (`0o600`) + `fsyncSync` + `renameSync` to `<casDir>/sha256/<prefix>/<sha256>`. |
| `ArtifactCasService.DownloadArtifact` | gRPC Server Stream | Streams `64 KiB` chunks from `offset` with optional server-side `selector` projection (`L<start>-L<end>` line ranges or `$.field.sub[0]` JSON subtrees). |
| `ArtifactCasStore.put / get` | TypeScript API | Caps `synopsis` at `≤ 200` whitespace tokens (preventing `O(H²)` prompt bloat) and populates `inline_small` only when `size_bytes ≤ 2048`. |

→ Deep dive: [01-ARTIFACT-CAS-VAULT.md](./docs/01-ARTIFACT-CAS-VAULT.md)

---

### 2. Monotonic `lease_epoch` Fencing & Durable WAL Outbox (`LeaseFenceAndWal`)

Guarantees **zero zombie split-brain streams** when 24/7 cloud containers restart or reconnect, and **zero lost tasks** when a cloud personal agent sleeps overnight.

| SQLite Table | Keying | Role |
| :--- | :--- | :--- |
| `plugin_leases` | `plugin_id PRIMARY KEY` | Tracks monotonic `lease_epoch`, active `session_id`, `instance_nonce`, and durable `last_acked_seq_no`. |
| `outbound_wal` | `seq_no AUTOINCREMENT`, `idempotency_key UNIQUE` | Persists server → plugin `TaskDispatch` / `TaskResume` frames while a peer is offline and replays unacked frames in strict `seq_no` order on reconnect. |

- **Atomic Epoch Bump (`Handshake`):** Runs inside `BEGIN IMMEDIATE`, increments `lease_epoch = lease_epoch + 1`, and marks `outbound_wal.acked = 1` for `seq_no ≤ mergedAck`.
- **Zombie Fencing (`OpenControlStream`):** Any inbound frame with `lease_epoch < active_epoch` is immediately rejected with `FAILED_PRECONDITION` (`ErrorNotice{ code: 'STALE_LEASE_EPOCH' }`) and the stale stream is closed.
- **Ping-Strike-Proof Keepalives:** Exchanges application-layer `DataHeartbeat` frames every `25s` (HTTP/2 `DATA` frames that reset cloud L7 proxy idle timers and HTTP/2 ping-strike counters) and proactively rotates streams every `900s` (`15m`) via `StreamRotateDrain`.

→ Deep dive: [02-TRANSPORT-LEASE-FENCING.md](./docs/02-TRANSPORT-LEASE-FENCING.md)

---

### 3. Built-In 3-Tier SQLite Shared Memory (`SharedMemoryEngine`)

Embedded Node.js `node:sqlite` (`WAL` mode + `FTS5` + 64-bit `BigInt` SimHash) serving `MemoryGovernanceService` (`PutMemory`, `QueryMemory`, `LinkMemory`, `ResolveMemoryConflict`).

| Tier | SQLite Table | FTS5 Indexed | Keying & Mutability | Lifecycle & Safeguards |
| :--- | :--- | :--- | :--- | :--- |
| **`TIER_SCRATCH`** | `scratch_memories` | **No** (prevents BM25 dilution) | `UNIQUE(graph_id, slot_id)` mutable upsert | Mandatory `ttl_sec ≤ 86400`; auto-purged on read/write. |
| **`TIER_EPISODIC`** | `episodic_memories` + `episodic_fts` | Yes (BM25 + recency) | Append-only, content-hash deduplicated | Rolling session and observation history; non-authoritative. |
| **`TIER_CANONICAL`** | `canonical_memories` + `canonical_fts` | Yes (BM25 + SimHash) | Partial unique index `(namespace, entity_id, attribute_slot) WHERE status = 'ACTIVE'` | Versioned `slot_revision`, optimistic CAS, strict DIFC integrity gate. |

- **Optimistic Slot CAS (`expected_slot_revision`):** Updates to an active canonical slot run in `BEGIN IMMEDIATE` and require `expected_slot_revision == current.slot_revision`; mismatches abort with gRPC `ABORTED` (`CAS_CONFLICT`).
- **Two-Stage Semantic Conflict Quarantine:**
  1. *Slot Alias Registry:* Normalizes synonyms before keying (e.g., `tz`, `timezone`, `local_tz` → `pref.timezone`; `release_date`, `video_launch_day` → `project.launch_date`).
  2. *64-bit SimHash + Token Overlap Sibling Probe:* Compares incoming values against `ACTIVE` siblings under `(namespace, entity_id)`. If SimHash Hamming distance `≤ 10` or token overlap `≥ 0.50` with a divergent value, commits as `status = 'CONFLICTED'`, writes a `CONFLICT_WITH` edge in `memory_links`, and returns `conflicts[]`.
- **Reflection-Storm Circuit Breaker:** Rejects with `RESOURCE_EXHAUSTED` when `is_background_trigger == true && causal_depth > 2`.
- **Structural Injection & Integrity Floor:** Rejects `TIER_CANONICAL` writes exceeding `512` chars or matching imperative prompt-override patterns; downgrades writes with integrity `< INTEGRITY_AGENT_INFERRED` to `status = 'PROPOSED'`.
- **Safe FTS5 Sanitization:** `sanitizeFtsQuery` extracts `[a-zA-Z0-9_]+` tokens, double-quotes each token, and joins with ` OR ` so punctuation never throws an FTS5 syntax error.

→ Deep dive: [03-SHARED-MEMORY-ENGINE.md](./docs/03-SHARED-MEMORY-ENGINE.md)

---

### 4. Zero-Trust DIFC Security Lattice & Ed25519 Step-Up (`DifcSecurityEngine`)

Defeats **Cross-Agent Confused Deputy** and indirect prompt injection attacks (e.g., untrusted live web/X data scraped by one agent attempting to trigger shell execution or external social publishing on another agent) and blocks secret exfiltration.

| Enforcement Layer | Mechanism |
| :--- | :--- |
| **Server-Owned Tool Effect Registry** | Clients cannot self-assert effect classes. Every `target_tool_id` maps to a server-authoritative `ServerToolPolicy` (`EFFECT_READ_ONLY`, `EFFECT_MEMORY_WRITE`, `EFFECT_EXTERNAL_MUTATION`, `EFFECT_PRIVILEGED_EXEC`) with minimum Biba integrity and allowed confidentiality egress bitmask. |
| **Biba × Bell-LaPadula Dual Lattice** | On `QueryMemory`: `I_turn ← min(I_turn, min_i I(m_i))` and `C_turn ← C_turn | (OR_i C(m_i))`. On `PutMemory`: `I_write ← min(I_turn, I_declared, I_plugin_ceiling)` — agents can only lower trust, never launder untrusted data upward. |
| **Exfiltration Hard-Deny** | If `(turn.conf_mask & ~policy.allowed_egress_conf_mask) != 0`, hard-denies with `CONFIDENTIALITY_EGRESS_VIOLATION` (non-bypassable). |
| **DLP Secret Scrubber (`scrubSecrets`)** | Redacts OpenAI (`sk-...`), Anthropic (`sk-ant-...`), Google (`AIza...`), GitHub (`ghp_...`), AWS (`AKIA...`), Bearer tokens, PEM private keys, and `.env` assignments into `[REDACTED_SECRET]` prior to persistence or cross-agent dispatch. |
| **Ed25519 Step-Up Approvals** | When `effect_class ≥ EFFECT_EXTERNAL_MUTATION` and `turn.integrity_rank < policy.min_required_integrity`, pauses the graph, persists a `PendingApprovalTicket` (with full `taint_lineage[]`) in SQLite `approval_tickets`, and unlocks only upon `GrantStepUpApproval` with a valid Ed25519 signature over `<ticket_id>|<payload_digest>|APPROVE`. Keypair (`ed25519_private.pem` / `ed25519_public.pem`) persists across restarts. |
| **Timing-Safe Auth & Namespace RBAC** | `crypto.timingSafeEqual` against the mesh secret or per-plugin `HMAC-SHA256(secret, plugin_id)`, plus exact/wildcard namespace checks (`project:*`). |

→ Deep dive: [04-DIFC-ZERO-TRUST-SECURITY.md](./docs/04-DIFC-ZERO-TRUST-SECURITY.md)

---

### 5. 5 Hot-Swappable Routing Protocols & Bandit Utility Router (`BanditUtilityRouter`)

Selects the highest-utility specialist across all 5 capability pillars (`RESEARCH`, `CONTENT`, `MEMORY`, `TASKS`, `CODING`), works seamlessly with 2–6+ connected agents, and defeats the **Fast-Fail Black-Hole Paradox**.

| Protocol (`routing.protocol`) | Selection Behavior |
| :--- | :--- |
| **`BANDIT_UTILITY`** *(default)* | Discounted Beta-Bernoulli quality posterior × log-saturated feature affinity × Little's Law queueing delay against configurable `pillar_sla_ms`. |
| **`STRICT_PRIORITY`** | Deterministic ordered routing per pillar from `preferred_plugins_by_pillar[pillar]`, failing over cleanly to #2, #3. |
| **`LOWEST_LATENCY`** | Ranks eligible healthy plugins by lowest EWMA latency / Little's Law estimated wait `W_hat`. |
| **`ROUND_ROBIN`** | Rotates dispatches evenly across eligible healthy plugins per pillar using an atomic per-pillar cursor. |
| **`STICKY_AFFINITY`** | Pins each `(namespace, pillar)` to a consistent healthy specialist plugin until it goes offline, saturates, or trips its circuit breaker. |

- **Discounted Beta-Bernoulli Posterior:** Seeded from `α_0 = 4w`, `β_0 = 4(1 - w)`. On every task outcome (`SUCCEEDED = 1.0`, `PARTIAL = 0.5`, `REFUSED / RATE_LIMITED / SCHEMA_INVALID / DEADLINE = 0.0`) or consumer NACK via `ReportArtifactFeedback`, updates `α ← γ·α + r` and `β ← γ·β + (1 - r)` (`γ = 0.97` default).
- **Feature Affinity & Little's Law Utility:** `Φ(a, τ) = 1 + k_f · ln(1 + popcount(F_a & F_opt))`, `W_hat = ((n_a + 1) / C_a) · L_hat`, and `U = (α / (α + β)) × Φ × (1 / (1 + W_hat / T_SLA))`.
- **Exponential Circuit Breaker & Leaf-Slot Reservation:** Opens immediately on `OUTCOME_RATE_LIMITED` or after `3` consecutive failures (`[15000, 60000, 300000]` ms cooldowns). Non-yielding plugins with `C_a ≥ 2` reserve `≥ 1` concurrency slot for `depth ≥ 1` leaf clarifications.

→ Deep dives: [05-BANDIT-UTILITY-ROUTER.md](./docs/05-BANDIT-UTILITY-ROUTER.md) · [08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md](./docs/08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md)

---

### 6. Kahn's DAG Scheduler, Yield/Resume Broker & WFG Deadlock Guard (`DeadlockAndYieldBroker`)

Orchestrates compound multi-pillar workflows with mathematical deadlock freedom and zero wasted concurrency slots during asynchronous peer clarifications.

- **Kahn's Topological Validation (`validateTaskDag`):** Enforces `1 ≤ |V| ≤ 8` (configurable via `dag.max_dag_nodes`), unique `node_id`s, valid single `CapabilityPillar` per node, and zero dependency cycles before dispatch.
- **Compound Decomposer (`decomposeCompoundPrompt`):** Turns a `CompoundPrompt` bitmask into a wired DAG following `MEMORY → RESEARCH → CODING / TASKS → CONTENT`, passing scoped `ContextSlice` `ArtifactRef`s along `DependencyEdge`s.
- **Park-and-Yield Continuation (`TaskYield` ↔ `TaskResume`):** Yielding plugins (`slot_released = true`) release their concurrency slot (`n_a ← n_a - 1`) while awaiting either a peer clarification (`yld.clarify`) or a dynamically forked child DAG (`yld.subgraph`), breaking Coffman's Hold-and-Wait condition.
- **Global Wait-For Graph (WFG) Deadlock Guard:** For non-yielding plugins (`slot_released = false`), `wouldCauseDeadlock(holder, target)` executes `O(V + E)` DFS reachability before blocking dispatch, rerouting or failing fast with `DEADLOCK_PREVENTED`.
- **Scoped Re-Entrancy & 1s Watchdog:** `hasTupleCycle` tracks `(plugin_id, pillar, intent_fingerprint)` tuples (allowing `Claude[CODING] → Grok[RESEARCH] → Claude[MEMORY]` while blocking infinite loops). A 1-second watchdog cancels stalled slot-holding attempts past `deadline_unix_ms`, emits `TaskCancel`, penalizes with `OUTCOME_DEADLINE_EXCEEDED`, and automatically fails over.

→ Deep dive: [06-DAG-SCHEDULER-AND-YIELD-BROKER.md](./docs/06-DAG-SCHEDULER-AND-YIELD-BROKER.md)

---

### 7. Unified Pure-gRPC Control Plane Server (`ControlPlaneServer`)

Binds **both** TCP/mTLS (`0.0.0.0:50051` for distributed 24/7 cloud clusters) and Unix Domain Sockets (`unix:///tmp/know-mesh/control.sock` for single-host deployments) with zero HTTP/REST endpoints.

| gRPC Service | Bound RPCs |
| :--- | :--- |
| **`pam.v1.ControlPlaneService`** | `Handshake`, `OpenControlStream`, `SubmitTaskGraph`, `AwaitTaskGraph`, `ReportArtifactFeedback` |
| **`pam.v1.ArtifactCasService`** | `UploadArtifact`, `DownloadArtifact` |
| **`pam.v1.MemoryGovernanceService`** | `PutMemory`, `QueryMemory`, `LinkMemory`, `ResolveMemoryConflict`, `InspectRoutes`, `ListApprovalTickets`, `GrantStepUpApproval`, `WatchMeshEvents`, `GetRuntimeSettings`, `UpdateRuntimeSettings`, `ResetRuntimeSettings` |

→ Deep dive: [07-CONTROL-PLANE-SERVER.md](./docs/07-CONTROL-PLANE-SERVER.md)

---

### 8. Persistent SQLite Runtime Settings & Live White-Label Branding (`RuntimeSettingsStore`)

Eliminates hardcoded routing parameters, SLAs, thresholds, aliases, security policies, and branding. Every configuration change persists to SQLite (`mesh_settings`) and hot-reloads in `< 1 ms` with zero server restart via `GetRuntimeSettings`, `UpdateRuntimeSettings`, and `ResetRuntimeSettings`.

| Settings Domain | Configurable Controls |
| :--- | :--- |
| **`routing`** | `protocol`, `forgetting_gamma`, `feature_affinity_factor`, `circuit_breaker_failure_threshold`, `circuit_breaker_cooldowns_ms`, `pillar_sla_ms`, `preferred_plugins_by_pillar`, `disabled_plugins`, `plugin_overrides` |
| **`dag`** | `max_dag_nodes`, `default_max_hops`, `default_clarify_rounds`, `default_deadline_ms`, `watchdog_interval_ms`, `default_fallbacks`, `pillar_default_tools` |
| **`memory`** | `simhash_hamming_threshold`, `token_overlap_threshold`, `max_scratch_ttl_sec`, `max_canonical_chars`, `max_causal_depth`, `canonical_min_integrity`, `slot_aliases`, `blocked_injection_phrases` |
| **`security`** | `dlp_enabled`, `custom_dlp_patterns`, `default_allowed_namespaces`, `tool_policies[]` |
| **`transport`** | `max_control_frame_bytes`, `max_data_chunk_bytes`, `inline_cas_max_bytes`, `max_synopsis_tokens`, `heartbeat_interval_sec`, `stream_rotate_after_sec`, `default_receive_credits`, `audit_history_limit` |
| **`branding`** | Live white-label `app_name`, `app_slug`, `cli_name`, and `token_prefix` (validated by `validateRuntimeSettings` and propagated to OAuth/MCP/UI) |

→ Deep dive: [08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md](./docs/08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md)

---

## Programmatic Usage

Start a standalone headless `ControlPlaneServer` in TypeScript (Node.js `>= 22.18` with native TypeScript execution):

```ts
import { ControlPlaneServer } from '@let-them-talk/core';

const server = new ControlPlaneServer({
  dbPath: './data/mesh.sqlite',           // or ':memory:' for ephemeral tests
  casDir: './data/cas',                   // SHA-256 content-addressed artifact vault
  sharedSecret: process.env.PAM_SHARED_SECRET!,
  tcpAddress: '0.0.0.0:50051',            // TCP/mTLS gRPC listener
  udsPath: '/tmp/know-mesh/control.sock', // optional local Unix Domain Socket
  onWakePlugin: (pluginId, seqNo, dispatch) => {
    console.log(`Wake ${pluginId} for seq=${seqNo} attempt=${dispatch.attempt_id}`);
  },
});

const { tcpPort, udsPath } = await server.start();
console.log(`ControlPlaneServer listening on TCP :${tcpPort} and UDS ${udsPath}`);

process.on('SIGINT', async () => {
  await server.stop();
  process.exit(0);
});
```

### Public Exports (`src/index.ts`)

| Export | Kind | Description |
| :--- | :--- | :--- |
| `ControlPlaneServer`, `ControlPlaneServerOptions` | Class / Type | Unified pure-gRPC control plane server |
| `ArtifactCasStore` | Class | SHA-256 content-addressed vault & slice projector |
| `LeaseFenceAndWal` | Class | Monotonic `lease_epoch` fencer & durable SQLite outbox |
| `SharedMemoryEngine`, `computeSimHash64Hex`, `hammingDistance64Hex`, `normalizeEntity`, `normalizeSlot`, `sanitizeFtsQuery` | Class / Functions | 3-tier SQLite WAL + FTS5 + SimHash shared memory engine |
| `DifcSecurityEngine`, `isNamespaceAllowed`, `scrubSecrets` | Class / Functions | Biba × Bell-LaPadula DIFC engine, DLP scrubber & Ed25519 step-up tickets |
| `BanditUtilityRouter` | Class | 5-protocol capability router, Beta-Bernoulli bandit & circuit breaker |
| `DeadlockAndYieldBroker`, `computeIntentFingerprint`, `decomposeCompoundPrompt`, `validateTaskDag` | Class / Functions | Kahn's DAG validator, compound decomposer, Yield/Resume & WFG deadlock guard |
| `RuntimeSettingsStore`, `validateRuntimeSettings`, `StoredSettingsSnapshot` | Class / Function / Type | SQLite-backed live runtime settings & branding store |

---

## Component Documentation Index

| # | Document | Subsystem |
| :-: | :--- | :--- |
| 01 | [01-ARTIFACT-CAS-VAULT.md](./docs/01-ARTIFACT-CAS-VAULT.md) | Content-Addressed Artifact Vault (`ArtifactCasStore`) & Context Slice Projections |
| 02 | [02-TRANSPORT-LEASE-FENCING.md](./docs/02-TRANSPORT-LEASE-FENCING.md) | Monotonic `lease_epoch` Fencing, Durable WAL Outbox & `25s` `DATA` Heartbeats |
| 03 | [03-SHARED-MEMORY-ENGINE.md](./docs/03-SHARED-MEMORY-ENGINE.md) | 3-Tier Shared Memory (`SCRATCH` / `EPISODIC` / `CANONICAL`, Slot CAS & 64-bit SimHash Quarantine) |
| 04 | [04-DIFC-ZERO-TRUST-SECURITY.md](./docs/04-DIFC-ZERO-TRUST-SECURITY.md) | Server-Owned `EffectClass`, Biba × Bell-LaPadula Lattice, DLP & Ed25519 Step-Up Approvals |
| 05 | [05-BANDIT-UTILITY-ROUTER.md](./docs/05-BANDIT-UTILITY-ROUTER.md) | Discounted Beta-Bernoulli Bandit, Little's Law Queueing & Circuit Breaker |
| 06 | [06-DAG-SCHEDULER-AND-YIELD-BROKER.md](./docs/06-DAG-SCHEDULER-AND-YIELD-BROKER.md) | Kahn's DAG Validator, Compound Decomposer, `TaskYield`/`TaskResume` & Global WFG |
| 07 | [07-CONTROL-PLANE-SERVER.md](./docs/07-CONTROL-PLANE-SERVER.md) | Unified Pure-gRPC Server (TCP/mTLS + UDS) & End-to-End Task Pipeline |
| 08 | [08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md](./docs/08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md) | Persistent SQLite Runtime Settings, 5 Hot-Swappable Protocols & Live Branding |

---

## Ecosystem Repositories

| Repository | Package | Role |
| :--- | :--- | :--- |
| [KnowAI-club/let-them-talk](https://github.com/KnowAI-club/let-them-talk) | `let-them-talk` | Parent monorepo, CLI (`ltt` / `pam`), Mission Control UI & Docker/Caddy 24/7 deployment |
| [KnowAI-club/let-them-talk-proto](https://github.com/KnowAI-club/let-them-talk-proto) | `@let-them-talk/proto` | Shared `pam.v1` Protocol Buffers contracts, bitmasks, wire limits & default settings |
| [**KnowAI-club/let-them-talk-core**](https://github.com/KnowAI-club/let-them-talk-core) | `@let-them-talk/core` | **This repo** — 24/7 headless pure-gRPC control plane, SQLite shared memory, DIFC & DAG router |
| [KnowAI-club/let-them-talk-plugins](https://github.com/KnowAI-club/let-them-talk-plugins) | `@let-them-talk/plugins` | Bidirectional gRPC Plugin SDK, Streamable HTTP MCP Cloud Ingress, OAuth 2.1 & 6 official agents |

---

<div align="center">

MIT © [KnowAI Club](https://github.com/KnowAI-club)

</div>
