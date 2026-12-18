# Component 02: Transport Lease Fencing & Durable Outbox WAL (`LeaseFenceAndWal`)

- **File:** `packages/core/src/lease-fence.ts`
- **gRPC Endpoints Served:** `ControlPlaneService.Handshake`, `ControlPlaneService.OpenControlStream`
- **24/7 Cloud Role:** Guarantees **zero zombie split-brain streams** when 24/7 cloud containers restart or reconnect, and guarantees **zero lost tasks** when a cloud personal agent sleeps/disconnects overnight.

---

## 1. Endpoints & API Data

### `ControlPlaneService.Handshake`
- **Input (`HandshakeRequest`):** `plugin_id`, `instance_nonce`, `protocol_version == 1`, `auth_token`, `last_acked_seq_no`, `supports_local_cas`, `supports_yield`, `max_concurrency`, `source_integrity_ceiling`, `pillars[]`, `allowed_namespaces[]`.
- **Output (`HandshakeResponse`):** `session_id`, monotonic `lease_epoch`, `server_last_acked_seq_no`, `local_cas_dir`, `heartbeat_interval_sec = 25`, `rotate_stream_after_sec = 900`, `public_approval_key_pem`.

### `ControlPlaneService.OpenControlStream`
- **Inbound (`PluginControlFrame`):** Carries `plugin_id`, `lease_epoch`, and `oneof frame` (`DataHeartbeat`, `CursorAck`, `TaskYield`, `TaskComplete`, `TaskProgress`).
- **Outbound (`ServerControlFrame`):** Carries `lease_epoch` and `oneof frame` (`DataHeartbeat`, `CursorAck`, `TaskDispatch`, `TaskResume`, `TaskCancel`, `StreamRotateDrain`, `ErrorNotice`).

---

## 2. SQLite WAL Tables & Data Processing Pipeline

| Table | Primary Key / Indexes | Purpose |
| :--- | :--- | :--- |
| `plugin_leases` | `plugin_id PRIMARY KEY` | Stores monotonic `lease_epoch`, active `session_id`, `instance_nonce`, and durable `last_acked_seq_no`. |
| `outbound_wal` | `seq_no AUTOINCREMENT`, `idempotency_key UNIQUE`, `idx_outbound_wal_plugin_acked(plugin_id, acked, seq_no)` | Durable server $\rightarrow$ plugin outbox persisting tasks while a cloud agent is offline/asleep. |

### Processing Rules
1. **Atomic Epoch Bump (`acquireLease`):** Runs inside `BEGIN IMMEDIATE`, increments `lease_epoch = lease_epoch + 1`, merges `last_acked_seq_no`, and marks `outbound_wal.acked = 1` for `seq_no <= mergedAck`.
2. **Zombie Fencing (`isEpochValid`):** Every frame arriving on `OpenControlStream` is checked against `plugin_leases.lease_epoch`. Any frame with `lease_epoch < active_epoch` is immediately rejected with `FAILED_PRECONDITION` (`ErrorNotice{ code: 'STALE_LEASE_EPOCH' }`) and the stale stream is closed.
3. **Idempotent Enqueue & Replay:** `enqueueOutbound` deduplicates on `idempotency_key` before inserting into `outbound_wal`. Upon reconnect, `getPendingOutbound(pluginId)` replays every unacknowledged frame in strict `seq_no` order up to the plugin's `receive_credits` window.
4. **Ping-Strike-Proof Keepalive:** Both sides exchange application-layer `DataHeartbeat` frames every `25s` (HTTP/2 `DATA` frames that reset cloud L7 proxy idle timers and reset HTTP/2 ping-strike counters to `0`).
