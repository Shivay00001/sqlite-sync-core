# Technical Requirements Document (TRD) — `sqlite-sync-core` (v0.7.1)

## 1. System Architecture

```text
+-------------------------------------------------------------------+
|                      Application / Edge Device                    |
|  Python App (SyncEngine)  |  JS/ESM Client  |  AI Agent (MCP)     |
+-------------------------------------------------------------------+
          | SQLite Triggers                    | HTTP / WS / .bundle
          v                                    v
+---------------------------+     +---------------------------------+
| Local SQLite (WAL mode)   |     | FastAPI Sync Node (app/node_app)|
| - user tables             |     | - Auth: X-API-Key RBAC or HMAC  |
| - sync_operations         |     | - Rate Limit + Body Size Guard  |
| - sync_conflicts          |     | - /sync/{push,pull,handshake}   |
| - sync_audit_chain (RO)   |     | - /ws/sync (auto-seal + metrics)|
+---------------------------+     | - /sync/audit/{pubkey,verify,   |
          |                       |               export}           |
          v                       +---------------------------------+
+---------------------------+                  |
| Rust Core C-ABI (ctypes)  |                  v
| libsqlite_sync_rs.so      |     +---------------------------------+
| - UUIDv7, HLC, VectorClock|     | External Anchors (Zero-Trust)   |
| - Sorted SHA-256 Ops Hash |     | - Append-only JSONL / ObjectLock|
| - RFC 8032 Ed25519 Sign   |     | - Optional Webhook Receiver     |
+---------------------------+     +---------------------------------+
```

## 2. Core Data Model (SQLite Tables)

- `sync_metadata`: Stores local `device_id`, `vector_clock`, and schema version metadata.
- `sync_operations`: Append-only operation log (`op_id` 16B UUIDv7, `device_id`, `parent_op_id`, `vector_clock`, `hlc`, `table_name`, `op_type`, `row_pk`, `old_values`, `new_values`, `schema_version`, `created_at`, `is_local`, `applied_at`).
- `sync_conflicts`: Tracks concurrent edits detected via vector clock incomparability with resolution state.
- `sync_audit_chain`: Append-only SHA-256 hash chain (`seq`, `op_id`, `device_id`, `table_name`, `op_type`, `created_at`, `payload_hash`, `prev_hash`, `entry_hash`, `sealed_at`), guarded by `BEFORE UPDATE` and `BEFORE DELETE` SQLite triggers.
- `sync_audit_anchors`: Records external anchor receipts (`seq`, `head_hash`, `device_id`, `anchored_at`, `anchor_target`, `signature_alg`, `public_key`, `signature`).

## 3. API & Transport Contracts

| Endpoint / Interface | Auth | Purpose | Limits / Guards |
|---|---|---|---|
| `GET /sync/health` | Public | Liveness probe | Lightweight JSON |
| `GET /sync/ready` | Public | Readiness probe (`PRAGMA quick_check`) | 503 if DB unhealthy |
| `GET /sync/metrics` | Public | Prometheus metrics (`sqlite_sync_up`, ops, conflicts) | Text 0.0.4 |
| `GET /sync/agent-card` | Public | AI capability discovery JSON | No secrets |
| `GET /sync/license` | Public | Active license tier & feature summary | Zero phone-home |
| `GET /sync/audit/pubkey` | Public | Ed25519 audit public key discovery | Public key only |
| `GET /sync/audit/verify` | Auth | Seal pending ops + verify chain & external anchor | Rate-limited |
| `GET /sync/audit/export` | Auth | Sign Ed25519/HMAC compliance cert + anchor | Rate-limited |
| `GET /sync/conflicts` | Auth | List unresolved conflicts | Rate-limited |
| `POST /sync/handshake` | Auth | Exchange vector clocks & safe migrations | 409 on unsafe schema |
| `POST /sync/push` | Auth (`READ_WRITE`/`ADMIN`) | Apply operation batch + auto-seal | `MAX_BUNDLE_OPERATIONS`, `MAX_BODY_BYTES`, device-ID match |
| `POST /sync/pull` | Auth | Paginated delta pull (`limit`, `has_more`) | `MAX_PULL_LIMIT = 10_000` |
| `WS /ws/sync` | Handshake Auth | Real-time `handshake`/`push`/`pull`/`conflict` | RBAC, device binding, batch limit, auto-seal |
| `sqlite-sync mcp <db>` | Local stdio | 12-tool JSON-RPC 2.0 MCP server | `mode=ro` + SQL allowlist for queries |

## 4. Scaling & Cost Estimate (1k / 100k / 1M Synced Operations per Day)

Because `sqlite-sync-core` runs local-first on standard SQLite + a single FastAPI/Rust container (no managed cloud sync DB):
- **1k ops/day (~10–50 edge devices):** Single 1 vCPU / 512 MB container or existing VPS (\$0–\$5/month infra; \$0 cloud sync fees).
- **100k ops/day (~500–2,000 devices):** 2 vCPU / 2 GB VM with WAL mode + periodic `LogCompactor.prune_acknowledged_ops()` + external JSONL anchor on S3/R2 (\$10–\$20/month infra; \$0 cloud sync fees).
- **1M ops/day (multi-region or OEM fleets):** Partitioned per-tenant/per-branch SQLite shards behind regional `SyncNode` instances + centralized Object Lock anchor store (\$40–\$100/month infra vs. thousands/month on metered cloud sync platforms).

## 5. Backup, Restore & Rollback Architecture

- **Hot Backup:** `sqlite-sync backup <src_db> <dst_db>` executes `sqlite3.Connection.backup()` safely under WAL concurrency, runs `PRAGMA integrity_check`, and atomically `os.replace()`s the target file.
- **Anchor Pairing:** Operators mirror `SQLITE_SYNC_AUDIT_ANCHOR_FILE` to immutable storage (`S3 Object Lock` / `R2`) so restored databases can always be re-verified via `sqlite-sync audit <db> --anchor-file <anchors.jsonl> --pubkey <pubkey_hex>`.
- **Rollback:** Stop node, restore verified backup DB (clearing `-wal`/`-shm`), redeploy prior container image tag, and verify `/sync/ready` + `/sync/audit/verify`.
