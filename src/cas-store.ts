import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { WireLimits } from '@let-them-talk/proto';
import type { ArtifactRef, MeshRuntimeSettings } from '@let-them-talk/proto';

export interface PutArtifactOptions {
  data: Buffer;
  mimeType: string;
  synopsis: string;
  expectedSha256?: string;
}

export class ArtifactCasStore {
  casDir: string;
  getSettings?: () => MeshRuntimeSettings;

  constructor(casDir: string, getSettings?: () => MeshRuntimeSettings) {
    this.casDir = path.resolve(casDir);
    this.getSettings = getSettings;
    fs.mkdirSync(path.join(this.casDir, 'sha256'), { recursive: true });
    fs.mkdirSync(path.join(this.casDir, 'tmp'), { recursive: true });
  }

  blobPath(sha256Hex: string): string {
    if (!/^[a-f0-9]{64}$/.test(sha256Hex)) {
      throw new Error(`Invalid SHA-256 hex digest: ${sha256Hex}`);
    }
    const prefix = sha256Hex.slice(0, 2);
    return path.join(this.casDir, 'sha256', prefix, sha256Hex);
  }

  normalizeSynopsis(synopsis: string, fallbackText: string): string {
    const maxTokens = this.getSettings?.().transport.max_synopsis_tokens ?? WireLimits.MAX_SYNOPSIS_TOKENS;
    const raw = (synopsis || fallbackText || 'binary artifact').trim();
    const tokens = raw.split(/\s+/);
    if (tokens.length <= maxTokens) return raw;
    return tokens.slice(0, maxTokens).join(' ') + ' ...';
  }

  put(opts: PutArtifactOptions): ArtifactRef {
    const sha256Hex = crypto.createHash('sha256').update(opts.data).digest('hex');
    if (opts.expectedSha256 && opts.expectedSha256 !== sha256Hex) {
      throw new Error(`CAS digest mismatch: expected ${opts.expectedSha256}, computed ${sha256Hex}`);
    }

    const targetPath = this.blobPath(sha256Hex);
    const dir = path.dirname(targetPath);
    fs.mkdirSync(dir, { recursive: true });

    if (!fs.existsSync(targetPath)) {
      const tmpPath = path.join(this.casDir, 'tmp', `${sha256Hex}.${crypto.randomUUID()}.tmp`);
      const fd = fs.openSync(tmpPath, 'wx', 0o600);
      try {
        fs.writeSync(fd, opts.data);
        fs.fsyncSync(fd);
      } finally {
        fs.closeSync(fd);
      }
      try {
        fs.renameSync(tmpPath, targetPath);
      } catch {
        // Another concurrent writer committed the identical immutable hash.
        if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath);
      }
    }

    const textPreview = opts.mimeType.startsWith('text/') || opts.mimeType === 'application/json'
      ? opts.data.toString('utf8').slice(0, 400)
      : `${opts.mimeType} (${opts.data.length} bytes)`;
    const synopsis = this.normalizeSynopsis(opts.synopsis, textPreview);
    const tokenEstimate = Math.max(1, Math.ceil(opts.data.length / 4));

    const ref: ArtifactRef = {
      sha256_hex: sha256Hex,
      mime_type: opts.mimeType || 'application/octet-stream',
      size_bytes: opts.data.length,
      token_estimate: tokenEstimate,
      synopsis,
    };

    const inlineMax = this.getSettings?.().transport.inline_cas_max_bytes ?? WireLimits.INLINE_CAS_MAX_BYTES;
    if (opts.data.length <= inlineMax) {
      ref.inline_small = opts.data;
    }

    return ref;
  }

  get(sha256Hex: string, selector?: string): Buffer {
    const targetPath = this.blobPath(sha256Hex);
    if (!fs.existsSync(targetPath)) {
      throw new Error(`Artifact not found in CAS: ${sha256Hex}`);
    }
    const raw = fs.readFileSync(targetPath);
    if (!selector) return raw;
    return this.applySelector(raw, selector);
  }

  applySelector(raw: Buffer, selector: string): Buffer {
    const trimmed = selector.trim();
    // Line slice selector: e.g., "L10-L40"
    const lineMatch = /^L(\d+)-L(\d+)$/i.exec(trimmed);
    if (lineMatch) {
      const start = Math.max(1, Number(lineMatch[1]));
      const end = Math.max(start, Number(lineMatch[2]));
      const lines = raw.toString('utf8').split('\n');
      return Buffer.from(lines.slice(start - 1, end).join('\n'), 'utf8');
    }

    // Simple JSONPath dot selector: e.g., "$.findings.top" or "$.items[0]"
    if (trimmed.startsWith('$.')) {
      try {
        const obj = JSON.parse(raw.toString('utf8'));
        const parts = trimmed.slice(2).split('.');
        let cur: any = obj;
        for (const p of parts) {
          const idxMatch = /^([a-zA-Z0-9_]+)\[(\d+)\]$/.exec(p);
          if (idxMatch) {
            cur = cur?.[idxMatch[1]]?.[Number(idxMatch[2])];
          } else {
            cur = cur?.[p];
          }
        }
        return Buffer.from(typeof cur === 'string' ? cur : JSON.stringify(cur ?? null), 'utf8');
      } catch {
        return raw;
      }
    }

    return raw;
  }
}
