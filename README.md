# `@let-them-talk/core` (`KnowAI-club/let-them-talk-core`)

24/7 Headless Pure-gRPC Control Server for **Let Them Talk** (`KnowAI-club/let-them-talk`). Zero REST APIs, zero external database dependencies (embedded SQLite WAL + FTS5 + 64-bit SimHash + SHA-256 Local/gRPC CAS).

## Component Documentation Index
1. [01-ARTIFACT-CAS-VAULT.md](./docs/01-ARTIFACT-CAS-VAULT.md) — Content-Addressed Store & Context Slice Projections
2. [02-TRANSPORT-LEASE-FENCING.md](./docs/02-TRANSPORT-LEASE-FENCING.md) — Monotonic `lease_epoch` Fencing, Durable WAL Outbox & `25s` `DATA` Heartbeats
3. [03-SHARED-MEMORY-ENGINE.md](./docs/03-SHARED-MEMORY-ENGINE.md) — Built-In 3-Tier Shared Memory (`SCRATCH` / `EPISODIC` / `CANONICAL` + Slot CAS + 64-bit SimHash Conflict Quarantine)
4. [04-DIFC-ZERO-TRUST-SECURITY.md](./docs/04-DIFC-ZERO-TRUST-SECURITY.md) — Server-Owned `EffectClass`, Biba $\times$ Bell-LaPadula Taint Lattice, DLP & Ed25519 Step-Up Approvals
5. [05-BANDIT-UTILITY-ROUTER.md](./docs/05-BANDIT-UTILITY-ROUTER.md) — Discounted Beta-Bernoulli Bandit + Little's Law Queueing Router & Circuit Breaker
6. [06-DAG-SCHEDULER-AND-YIELD-BROKER.md](./docs/06-DAG-SCHEDULER-AND-YIELD-BROKER.md) — Kahn's DAG Validator, Compound Decomposer, `TaskYield`/`TaskResume` & Global Wait-For Graph
7. [07-CONTROL-PLANE-SERVER.md](./docs/07-CONTROL-PLANE-SERVER.md) — Unified Pure-gRPC Server (TCP/mTLS + UDS)
8. [08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md](./docs/08-RUNTIME-SETTINGS-AND-ROUTING-PROTOCOLS.md) — Persistent SQLite Runtime Settings, 5 Hot-Swappable Routing Protocols & Zero-Hardcoding Controls
