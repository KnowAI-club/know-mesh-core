import crypto from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';

export interface WalEntry {
  seq_no: number;
  plugin_id: string;
  idempotency_key: string;
  frame_type: string;
  frame_json: string;
  acked: number;
  created_at_ms: number;
}

export interface LeaseState {
  plugin_id: string;
  lease_epoch: number;
  session_id: string;
  instance_nonce: string;
  last_acked_seq_no: number;
  updated_at_ms: number;
}

export class LeaseFenceAndWal {
  db: DatabaseSync;

  constructor(db: DatabaseSync) {
    this.db = db;
    this.initSchema();
  }

  initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS plugin_leases (
        plugin_id TEXT PRIMARY KEY,
        lease_epoch INTEGER NOT NULL DEFAULT 0,
        session_id TEXT NOT NULL,
        instance_nonce TEXT NOT NULL,
        last_acked_seq_no INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS outbound_wal (
        seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
        plugin_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL UNIQUE,
        frame_type TEXT NOT NULL,
        frame_json TEXT NOT NULL,
        acked INTEGER NOT NULL DEFAULT 0,
        created_at_ms INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_outbound_wal_plugin_acked
        ON outbound_wal(plugin_id, acked, seq_no);
    `);
  }

  /**
   * Atomically increments lease_epoch for plugin_id, fencing any stale/zombie streams.
   */
  acquireLease(pluginId: string, instanceNonce: string, clientLastAckedSeq: number): LeaseState {
    const now = Date.now();
    const sessionId = `sess_${pluginId}_${crypto.randomBytes(6).toString('hex')}`;

    this.db.exec('BEGIN IMMEDIATE');
    try {
      const existing = this.db
        .prepare('SELECT lease_epoch, last_acked_seq_no FROM plugin_leases WHERE plugin_id = ?')
        .get(pluginId) as { lease_epoch: number; last_acked_seq_no: number } | undefined;

      const nextEpoch = (existing?.lease_epoch ?? 0) + 1;
      const mergedAck = Math.max(existing?.last_acked_seq_no ?? 0, clientLastAckedSeq || 0);

      if (existing) {
        this.db
          .prepare(
            `UPDATE plugin_leases
             SET lease_epoch = ?, session_id = ?, instance_nonce = ?, last_acked_seq_no = ?, updated_at_ms = ?
             WHERE plugin_id = ?`,
          )
          .run(nextEpoch, sessionId, instanceNonce, mergedAck, now, pluginId);
      } else {
        this.db
          .prepare(
            `INSERT INTO plugin_leases(plugin_id, lease_epoch, session_id, instance_nonce, last_acked_seq_no, updated_at_ms)
             VALUES(?, ?, ?, ?, ?, ?)`,
          )
          .run(pluginId, nextEpoch, sessionId, instanceNonce, mergedAck, now);
      }

      if (mergedAck > 0) {
        this.db
          .prepare('UPDATE outbound_wal SET acked = 1 WHERE plugin_id = ? AND seq_no <= ?')
          .run(pluginId, mergedAck);
      }

      this.db.exec('COMMIT');
      return {
        plugin_id: pluginId,
        lease_epoch: nextEpoch,
        session_id: sessionId,
        instance_nonce: instanceNonce,
        last_acked_seq_no: mergedAck,
        updated_at_ms: now,
      };
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  getActiveEpoch(pluginId: string): number {
    const row = this.db
      .prepare('SELECT lease_epoch FROM plugin_leases WHERE plugin_id = ?')
      .get(pluginId) as { lease_epoch: number } | undefined;
    return row?.lease_epoch ?? 0;
  }

  isEpochValid(pluginId: string, epoch: number): boolean {
    const active = this.getActiveEpoch(pluginId);
    return active > 0 && epoch === active;
  }

  /**
   * Persists an outbound control frame in durable WAL before delivery.
   * Deduplicates by idempotency_key so retries never create duplicate task dispatches.
   */
  enqueueOutbound(
    pluginId: string,
    idempotencyKey: string,
    frameType: string,
    framePayload: Record<string, unknown>,
  ): { seqNo: number; deduplicated: boolean } {
    const existing = this.db
      .prepare('SELECT seq_no FROM outbound_wal WHERE idempotency_key = ?')
      .get(idempotencyKey) as { seq_no: number } | undefined;
    if (existing) {
      return { seqNo: existing.seq_no, deduplicated: true };
    }

    const res = this.db
      .prepare(
        `INSERT INTO outbound_wal(plugin_id, idempotency_key, frame_type, frame_json, acked, created_at_ms)
         VALUES(?, ?, ?, ?, 0, ?)`,
      )
      .run(pluginId, idempotencyKey, frameType, JSON.stringify(framePayload), Date.now());

    return { seqNo: Number(res.lastInsertRowid), deduplicated: false };
  }

  getPendingOutbound(pluginId: string, limit = 64): WalEntry[] {
    return this.db
      .prepare(
        `SELECT seq_no, plugin_id, idempotency_key, frame_type, frame_json, acked, created_at_ms
         FROM outbound_wal
         WHERE plugin_id = ? AND acked = 0
         ORDER BY seq_no ASC
         LIMIT ?`,
      )
      .all(pluginId, limit) as unknown as WalEntry[];
  }

  ackUpTo(pluginId: string, seqNo: number): void {
    if (seqNo <= 0) return;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db
        .prepare('UPDATE outbound_wal SET acked = 1 WHERE plugin_id = ? AND seq_no <= ?')
        .run(pluginId, seqNo);
      this.db
        .prepare(
          `UPDATE plugin_leases
           SET last_acked_seq_no = MAX(last_acked_seq_no, ?), updated_at_ms = ?
           WHERE plugin_id = ?`,
        )
        .run(seqNo, Date.now(), pluginId);
      this.db.exec('COMMIT');
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }
}
