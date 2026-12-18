# Component 01: Content-Addressed Artifact Vault (`ArtifactCasStore`)

- **File:** `packages/core/src/cas-store.ts`
- **gRPC Service Served:** `pam.v1.ArtifactCasService` (`UploadArtifact`, `DownloadArtifact`)
- **24/7 Cloud Role:** Decouples binary and large text payloads (browser screenshots, code diffs, research reports, social media assets) from the `64 KiB` gRPC Control Stream and SQLite WAL outbox. Supports **remote multi-container 24/7 cloud streaming** (`ArtifactCasService`) AND **zero-copy local FS commits** when co-located on a single VPS.

---

## 1. Endpoints & Methods

| Endpoint / Method | Mode | Input Schema | Output Schema |
| :--- | :--- | :--- | :--- |
| `ArtifactCasService.UploadArtifact` | gRPC Client Stream | `stream ArtifactChunk` (`sha256_hex`, `mime_type`, `synopsis`, `offset`, `data <= 64 KiB`) | `ArtifactRef` (`sha256_hex`, `mime_type`, `size_bytes`, `token_estimate`, `synopsis`, optional `inline_small <= 2 KiB`) |
| `ArtifactCasService.DownloadArtifact` | gRPC Server Stream | `DownloadArtifactRequest` (`sha256_hex`, `offset`, optional `selector`) | `stream ArtifactChunk` (`64 KiB` chunks starting at `offset`) |
| `ArtifactCasStore.put(opts)` | Internal TS API | `{ data: Buffer, mimeType, synopsis, expectedSha256? }` | `ArtifactRef` |
| `ArtifactCasStore.get(sha256Hex, selector?)` | Internal TS API | `sha256Hex` (64-char hex), optional `selector` (`L10-L40` or `$.path`) | `Buffer` |

---

## 2. Internal Data Processing Pipeline

1. **Digest Computation & Verification:** Computes SHA-256 over the full byte stream. If `expectedSha256` was provided by the uploader and mismatches, throws immediately without touching disk.
2. **Atomic Crash-Safe Storage:** Writes payload to `<casDir>/tmp/<sha256>.<uuid>.tmp` using `O_EXCL` (`0o600`), calls `fsyncSync`, and atomically `renameSync`s to `<casDir>/sha256/<first-2-hex>/<sha256>`. Duplicate writes are idempotent no-ops.
3. **Bounded Synopsis & Inline Fast-Path:** Truncates `synopsis` to `<= 200` whitespace tokens so downstream agents never suffer $O(H^2)$ prompt bloat. Populates `inline_small` **only** when `size_bytes <= 2048`.
4. **Server-Side Context Slice Projection (`applySelector`):**
   - `L<start>-L<end>` extracts exact 1-indexed line ranges before streaming over gRPC.
   - `$.field.sub[0]` parses JSON artifacts and extracts only the requested subtree before streaming.
