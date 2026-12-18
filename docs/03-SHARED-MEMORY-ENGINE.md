# Component 03: Built-In 3-Tier Control Server Shared Memory (`SharedMemoryEngine`)

- **File:** `packages/core/src/memory-engine.ts`
- **gRPC Endpoints Served:** `MemoryGovernanceService.PutMemory`, `MemoryGovernanceService.QueryMemory`, `MemoryGovernanceService.LinkMemory`, `MemoryGovernanceService.ResolveMemoryConflict`
- **Storage Backend:** Embedded Node.js `node:sqlite` (`WAL` mode + `FTS5` virtual tables + 64-bit `BigInt` SimHash) — zero external database servers required for 24/7 cloud or local deployments.

---

## 1. Endpoints & API Data

| RPC Endpoint | Request Fields | Response Fields |
| :--- | :--- | :--- |
| `PutMemory` | `plugin_id`, `turn_id`, `idempotency_key`, `tier`, `slot_id`, `canonical { namespace, entity_id, attribute_slot }`, `value_text`, `expected_slot_revision`, `declared_integrity`, `conf_mask`, `causal_depth`, `is_background_trigger`, `source_uri`, `ttl_sec` | `record` (`MemoryRecord`), `deduplicated` (`bool`), `conflicts[]` (`MemoryRecord[]`), `dlp_redactions` (`uint32`) |
| `QueryMemory` | `plugin_id`, `turn_id`, `namespace`, `fts_query`, `tiers[]`, `scratch_graph_id`, `min_integrity`, `include_superseded`, `limit <= 25` | `records[]`, `resulting_turn_integrity`, `resulting_turn_conf_mask` |
| `LinkMemory` | `plugin_id`, `from_memory_id`, `to_memory_id`, `relation` (`DEPENDS_ON`, `PART_OF`, `CONFLICT_WITH`, `DERIVED_FROM`) | `Ack { ok, message }` |
| `ResolveMemoryConflict` | `plugin_id`, `winning_memory_id`, `losing_memory_id`, `resolution_note` | Updated winning `MemoryRecord` |

---

## 2. Three-Tier Storage Architecture & SQLite Schema

| Tier | SQLite Table | FTS5 Indexed? | Keying & Mutability | Lifecycle |
| :--- | :--- | :--- | :--- | :--- |
| **`TIER_SCRATCH`** | `scratch_memories` | **NO** (prevents BM25 dilution) | `UNIQUE(graph_id, slot_id)` mutable upsert | Mandatory `ttl_sec <= 86400`; auto-purged on every read/write |
| **`TIER_EPISODIC`** | `episodic_memories` + `episodic_fts` | Yes (recency + BM25) | Append-only, content-hash deduplicated | Rolling session & observation history; non-authoritative |
| **`TIER_CANONICAL`** | `canonical_memories` + `canonical_fts` | Yes (BM25 + SimHash) | Partial unique index `(namespace, entity_id, attribute_slot) WHERE status = 'ACTIVE'` | Versioned `slot_revision`, optimistic CAS, strict DIFC integrity gate |

---

## 3. Data Processing Pipeline & Invariants

1. **Reflection-Storm Breaker:** Rejects with `RESOURCE_EXHAUSTED` if `is_background_trigger == true && causal_depth > 2`.
2. **DIFC Integrity Floor on Canonical Truth:** Any write with effective integrity `< INTEGRITY_AGENT_INFERRED` (e.g., `grok-bot` live web scrapes) is downgraded to `status = 'PROPOSED'` and excluded from active canonical recall.
3. **Structural Injection Guard:** Rejects `TIER_CANONICAL` writes exceeding `512` chars or containing imperative prompt-override patterns.
4. **Optimistic Slot Compare-And-Swap (`BEGIN IMMEDIATE`):** Updating an active canonical slot requires `expected_slot_revision == current.slot_revision`. Mismatch aborts with gRPC `ABORTED` (`CAS_CONFLICT`). Matching revision atomically marks the old row `SUPERSEDED`, inserts a `SUPERSEDES` graph edge, and increments `slot_revision`.
5. **Two-Stage Semantic Conflict Quarantine:**
   - *Stage 1 (Alias Normalization):* Maps known synonyms (`tz`, `timezone`, `local_tz` $\rightarrow$ `pref.timezone`; `release_date`, `video_launch_day` $\rightarrow$ `project.launch_date`).
   - *Stage 2 (64-bit SimHash + Token Overlap Sibling Probe):* Compares incoming value against all `ACTIVE` sibling slots under `(namespace, entity_id)`. If 64-bit SimHash Hamming distance `<= 10` OR token overlap `>= 0.50` with a divergent value, commits the incoming record as `status = 'CONFLICTED'`, creates a `CONFLICT_WITH` link in `memory_links`, and returns `conflicts[]`.
6. **Safe FTS5 Query Sanitization:** Extracts `[a-zA-Z0-9_]+` tokens, double-quotes each token, and joins with ` OR ` so natural-language punctuation never throws an SQLite FTS5 syntax error.
7. **Canonical Conflict Resolution (`resolveConflict`):** Inside `BEGIN IMMEDIATE`, validates `winning_memory_id` (throws gRPC `NOT_FOUND (5)` if absent), supersedes any other `ACTIVE` row on `(winner.namespace, winner.entity_id, winner.attribute_slot)` with `status = 'SUPERSEDED', superseded_by = winning_memory_id`, increments `slot_revision`, promotes the winning row to `status = 'ACTIVE'`, and if `losing_memory_id` is supplied marks it `SUPERSEDED` and records a `RESOLVED_OVER` edge in `memory_links`.
