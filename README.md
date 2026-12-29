# sqlite-sync-core

Built by [VisionQuantech](https://visionquantech.com) — AI agents, apps & tools for small businesses.

A dependency-grade, local-first, offline-first SQLite synchronization primitive. Captures database changes as structured operations via atomic SQLite triggers, packages them into self-contained bundles, and applies them deterministically across disconnected devices.

Includes both the **Python synchronization engine / server / CLI** and a pure-**Rust core primitives crate (`rust/sqlite-sync-rs`)** with matching wire formats, canonical JSON ordering, UUIDv7 layout, HLC packing, and SHA-256 bundle hashing.

![Python](https://img.shields.io/badge/Python-3.11%2B-blue)
![Rust](https://img.shields.io/badge/Rust-2021%20edition-orange)
![Docker](https://img.shields.io/badge/Docker-Multi--stage-2496ED)
![License](https://img.shields.io/badge/License-AGPL--3.0-green)

## Features

- **Atomic Change Capture**: SQLite triggers record `INSERT`, `UPDATE`, and `DELETE` operations inside the user transaction (supports single and composite primary keys, regardless of column order).
- **Deterministic Ordering & Idempotency**: Vector clocks + UUIDv7 tie-breakers guarantee identical replay; SHA-256 content hashes are computed over sorted operation IDs.
- **Explicit Conflict Detection & Resolution**: Tracks concurrent edits in `sync_conflicts` with `NoOpResolver` (manual `resolve_conflict`), `LWWResolver` (row-level & field-level, including `DELETE` conflicts), and `CustomResolver`.
- **Self-Contained Bundles**: Export/import delta `.bundle` SQLite files with full integrity checks.
- **HTTP & WebSocket Transports**: FastAPI server supporting both **per-device API keys with RBAC** (`X-API-Key` via `SQLITE_SYNC_AUTH_DB_PATH`: `READ_ONLY`/`READ_WRITE`/`ADMIN`) and **HMAC-SHA256 request signing** (`X-Sync-*` headers with persistent nonce replay protection), device-ID anti-spoofing, bounded sliding-window rate limiting (`SQLITE_SYNC_RATE_LIMIT_RPM` with idle bucket pruning), request body size limit (`SQLITE_SYNC_MAX_BODY_BYTES`), optional CORS (`SQLITE_SYNC_CORS_ORIGINS`), mandatory constant-time WebSocket handshake auth + RBAC + device-ID binding, pull pagination (`limit`/`has_more`), sanitized errors, `/sync/health`, `/sync/ready` (SQLite `quick_check`), `/sync/metrics` (Prometheus), `/sync/conflicts`, `/sync/handshake`, `/sync/push`, `/sync/pull`, and `/ws/sync`.
- **P2P & Unified Server**: `SyncNode` runs the unified hardened FastAPI/uvicorn server (HMAC + per-device API key RBAC, `/sync/ready`, `/sync/metrics`, `/sync/conflicts`, `/ws/sync`) with a thread-safe `MultiPeerSyncManager` discovery callback bridge (`UDP` worker thread → `asyncio` loop) and graceful shutdown.
- **Enterprise Hardening**: Strict SQL identifier allowlisting & reserved-table blocking in `apply.py`, safe remote migration DDL reconstruction (never blindly executes untrusted SQL), foreign-key-safe `LogCompactor.prune_acknowledged_ops()`, unique nested savepoints in `CrashSafeExecutor`, and `SQLITE_SYNC_ENV=production` default-secret refusal.
- **Schema Evolution & Log Compaction**: Safe additive migrations (`add_column`), snapshots, and log pruning via `LogCompactor`.
- **Rust Core Library (`rust/sqlite-sync-rs`)**: Zero-dependency Rust library (`rlib` + C-ABI `cdylib` `libsqlite_sync_rs.so`) and CLI (`sqlite-sync-rs`) implementing FIPS 180-4 SHA-256 op hashing, UUIDv7, `Hlc`/`HLClock`, canonical `VectorClock`, deterministic ordering, and LWW merge. Loaded **in-process via `ctypes`** in `sqlite_sync.rust_backend` (wired into bundle generation & validation), with CLI subprocess and pure-Python fallbacks (`SQLITE_SYNC_RS_DISABLED=1` to force Python).
- **USP — Tamper-Evident Audit Chain, Ed25519 Signatures & External Anchoring**: Built-in FIPS 180-4 SHA-256 hash-chained ledger (`sync_audit_chain`) over `sync_operations` that detects payload tampering, deleted rows, forged hashes, or sequence gaps — plus **asymmetric RFC 8032 Ed25519** signed compliance certificates (public-key verifiable, zero shared secret, powered by pure-Rust C-ABI) and **external hash anchoring** (append-only JSONL / webhook) that defeats even full-chain rewrites by a rogue DBA (`SyncEngine.anchor_audit_chain()`, `verify_audit_anchor()`, `export_compliance_report()`, `sqlite-sync keygen`, `sqlite-sync audit`, `GET /sync/audit/{verify,export}`, MCP `sync_audit_*`). Try the runnable 2-minute buyer demo: `PYTHONPATH=src python3 examples/car_pdi_demo.py`.
- **AI Agent Ready (MCP + Discovery)**: Built-in zero-dependency **Model Context Protocol (MCP)** JSON-RPC 2.0 server (`sqlite-sync mcp <db_path>`) with 12 safe tools (including strictly read-only `sync_query_readonly`, `sync_audit_verify`, `sync_audit_export`, and `sync_audit_verify_anchor`), `GET /sync/agent-card` discovery endpoint, [AGENTS.md](AGENTS.md), and [llms.txt](llms.txt).
- **Commercial Dual-License Ready**: Open-source **AGPL-3.0** + offline **Commercial License** (`COMMERCIAL_LICENSE.md`, zero-telemetry **asymmetric Ed25519 `SSLC2.*`** + legacy HMAC-SHA256 `SSLC.*` license verification in `sqlite_sync.licensing`, `sqlite-sync license`).
- **JS/ESM SDK & C-ABI Header**: Zero-dependency client SDK (`sdk/js/sqlite-sync-client.mjs`) and C header (`rust/sqlite-sync-rs/include/sqlite_sync_rs.h`).
- **Production Dockerization**: Multi-stage `Dockerfile` (builds `sqlite-sync-rs` + `libsqlite_sync_rs.so` → copies both into Python FastAPI non-root `sqlitesync` runtime) and two-node `docker-compose.yml` — **verified passing in GitHub Actions Docker CI**.

## Installation

### Python Package

```bash
git clone https://github.com/shivay00001/sqlite-sync-core.git
cd sqlite-sync-core
pip install -e ".[dev,server]"
```

### Rust Core Crate (`sqlite-sync-rs`)

```bash
cd rust/sqlite-sync-rs
cargo test
cargo build --release
./target/release/sqlite-sync-rs self-test
```

## Quick Start (Python)

```python
from sqlite_sync import SyncEngine

with SyncEngine("device_a.db") as engine_a, SyncEngine("device_b.db") as engine_b:
    engine_a.initialize()
    device_b_id = engine_b.initialize()

    for eng in (engine_a, engine_b):
        eng.connection.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
        eng.enable_sync_for_table("notes")

    engine_a.connection.execute("INSERT INTO notes VALUES (1, 'hello offline')")
    engine_a.generate_bundle(device_b_id, "delta.bundle")
    result = engine_b.import_bundle("delta.bundle")
    print(f"Applied {result.applied_count} operations")
```

## CLI Usage

```bash
# Initialize and register a table
sqlite-sync init app.db --table tasks

# Start the HTTP/WebSocket sync server
sqlite-sync serve app.db --host 0.0.0.0 --port 8000

# Inspect status, vector clock, conflicts, audit chain, and license tier
sqlite-sync status app.db

# Resolve a conflict manually
sqlite-sync resolve app.db --id <conflict_id_hex> --strategy remote

# Create a snapshot or apply an additive schema migration
sqlite-sync snapshot app.db
sqlite-sync migrate app.db --table tasks --add-column priority --type INTEGER

# USP: Generate Ed25519 keys, seal/verify audit chain, anchor externally, and export compliance certificate
sqlite-sync keygen
sqlite-sync audit app.db --verify
sqlite-sync audit app.db --ed25519-seed <seed_hex> --anchor-out anchors.jsonl --export cert.json
sqlite-sync audit app.db --anchor-file anchors.jsonl --pubkey <pubkey_hex>

# Crash-safe hot backup (safe in WAL mode while server is running)
sqlite-sync backup app.db backups/app_backup.db

# Commercial SSLC2 license issuance & offline verification
sqlite-sync issue-license --licensee "Acme Corp" --tier startup --days 365 --ed25519-seed <seed_hex>
sqlite-sync license --key "SSLC2...." --pubkey <pubkey_hex>

# Run built-in MCP JSON-RPC 2.0 stdio server for AI agents
sqlite-sync mcp app.db

# Rust core utility CLI
sqlite-sync-rs uuid7
sqlite-sync-rs hlc node-a
sqlite-sync-rs vc-merge '{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": 2}' '{"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb": 1}'
sqlite-sync-rs hash-ops <op_id_hex_1> <op_id_hex_2>
```

## Docker

### Single Node

```bash
docker build -t sqlite-sync-core .
docker run -p 8000:8000 \
  -e SQLITE_SYNC_ENV=production \
  -e SQLITE_SYNC_SIGNING_SECRET="replace-with-32-plus-byte-random-secret" \
  -v sqlite_sync_data:/data \
  sqlite-sync-core
```

### Two-Node Compose Setup

```bash
SQLITE_SYNC_SIGNING_SECRET="shared-secret" docker compose up --build
```

- Node A: `http://localhost:8000/sync/health`
- Node B: `http://localhost:8001/sync/health`

## Backup, Restore & Rollback

- **Hot Online Backup (Zero Downtime):** `sqlite-sync backup /data/sync_server.db /backups/sync_$(date +%F_%H%M).db` uses SQLite's online `backup()` API and verifies `PRAGMA integrity_check == ok` before atomic rename.
- **External Anchor Continuity:** Back up your `SQLITE_SYNC_AUDIT_ANCHOR_FILE` (`*.jsonl`) alongside DB backups on separate write-once storage (e.g., S3/R2 Object Lock) so audit chain verification detects tampering across restores.
- **Restore Procedure:** Stop the node (`docker compose stop` or `SIGTERM`), verify the backup via `sqlite3 backup.db "PRAGMA integrity_check;"` and `sqlite-sync audit backup.db --anchor-file anchors.jsonl --pubkey <pubkey_hex>`, atomically replace the live DB (removing stale `-wal`/`-shm` sidecars), and restart.
- **Application Rollback:** Sync metadata tables (`sync_operations`, `sync_audit_chain`, `sync_metadata`) are additive; downgrade container image tag and restore the pre-migration backup snapshot if rolling back schema changes.
- **RPO / RTO Target:** Recommended RPO <= 15 min (periodic `sqlite-sync backup` + external anchor), RTO <= 5 min.

## Testing

```bash
# Rust core crate tests + self-test
cd rust/sqlite-sync-rs && cargo test && cargo build --release && ./target/release/sqlite-sync-rs self-test && cd ../..

# Python unit + integration + security + USP + E2E tests (Rust cdylib enforced)
SQLITE_SYNC_REQUIRE_RUST=1 pytest tests/ -v

# Enterprise module checks
python test_enterprise.py

# Syntax-check JS/ESM SDK
node --check sdk/js/sqlite-sync-client.mjs

# 2-minute Car-PDI tamper-evidence & external-anchor demo
PYTHONPATH=src python3 examples/car_pdi_demo.py
```

## Documentation & Release Artifacts

- [AGENTS.md](AGENTS.md) — AI agent guide, MCP config, security invariants
- [docs/API.md](docs/API.md) — Core Python & transport API reference
- [PRD.md](PRD.md) & [TRD.md](TRD.md) — Product requirements, architecture, scaling & cost model
- [AUDIENCE_GTM.md](AUDIENCE_GTM.md) & [RETENTION_UX.md](RETENTION_UX.md) — Target personas, positioning & developer onboarding UX
- [SECURITY_CHECKLIST.md](SECURITY_CHECKLIST.md) — OWASP API Top 10 & production security gate verification
- [COMMERCIAL_VALUE.md](COMMERCIAL_VALUE.md) & [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) — ROI & dual-license terms

## Contributing

Contributions, issues, and feature requests are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).

## License & Commercial Licensing

Dual-licensed by [VisionQuantech](https://visionquantech.com):
- **Community Edition (`AGPL-3.0`):** Free for open-source and evaluation use. See [LICENSE](LICENSE).
- **Commercial License (`SSLC2` Offline Ed25519 Key):** Ship closed-source apps, proprietary SaaS, or OEM edge products without AGPL-3.0 source disclosure (**Startup** ₹24,999/yr | \$299/yr; **Growth** ₹64,999/yr | \$799/yr; **Enterprise/OEM** ₹1,99,000/yr+ | \$2,499/yr+). See [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) or visit [visionquantech.com](https://visionquantech.com).
