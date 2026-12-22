# AGENTS.md — Guide for AI Agents & Auditors

`sqlite-sync-core` is an offline-first, local-first SQLite synchronization core with:
- Atomic SQLite trigger-based change capture (`INSERT` / `UPDATE` / `DELETE`, single & composite PKs)
- Deterministic vector-clock ordering, HLC timestamps, and idempotent `.bundle` import/export
- Explicit conflict detection (`sync_conflicts`) with `NoOpResolver` (manual), `LWWResolver` (row/field + DELETE), and `CustomResolver`
- Unified hardened FastAPI/uvicorn server (HMAC-SHA256 signing **and** per-device `X-API-Key` RBAC, WebSocket `/ws/sync`, rate limiting, body limits, `/sync/ready`, `/sync/metrics`, `/sync/conflicts`, `/sync/agent-card`)
- In-process pure-Rust C-ABI shared library (`rust/sqlite-sync-rs` → `libsqlite_sync_rs.so` / `.dylib` / `.dll` + CLI `sqlite-sync-rs` + C header `include/sqlite_sync_rs.h`) loaded via `ctypes` with CLI & pure-Python fallbacks
- Built-in **MCP JSON-RPC 2.0 server** (`sqlite-sync mcp <db_path>`) exposing 12 safe agent tools (including `sync_audit_verify`, `sync_audit_export`, `sync_audit_verify_anchor`)
- **Tamper-Evident Audit Chain USP** (`src/sqlite_sync/audit/integrity_chain.py`): SHA-256 hash-chained `sync_audit_chain` ledger + **asymmetric RFC 8032 Ed25519** (Rust C-ABI) signed compliance certificates + **external hash anchoring** (append-only JSONL / webhook) defeating full-chain rewrites (`GET /sync/audit/{verify,export}`, `sqlite-sync audit`, `sqlite-sync keygen`)
- Zero-dependency JS/ESM client SDK (`sdk/js/sqlite-sync-client.mjs`)
- Runnable 2-minute Car-PDI buyer demo (`examples/car_pdi_demo.py`)
- Dual-license model: **AGPL-3.0** + offline **Commercial License** (`COMMERCIAL_LICENSE.md`, `src/sqlite_sync/licensing.py` — asymmetric `SSLC2.*` Ed25519 & legacy `SSLC.*` HMAC)

## Run & Verify

```bash
# 1. Build Rust cdylib & CLI and run unit + FFI tests
cd rust/sqlite-sync-rs && cargo test && cargo build --release && cd ../..

# 2. Install Python package with dev & server dependencies
pip install -e ".[dev,server]"

# 3. Run full Python test suite (unit + security + stress + 2-node FastAPI + 10k bulk + MCP + licensing)
SQLITE_SYNC_REQUIRE_RUST=1 pytest tests/ -v --cov=sqlite_sync

# 4. Run enterprise module verification
python test_enterprise.py

# 5. Syntax-check JS SDK
node --check sdk/js/sqlite-sync-client.mjs
```

## Docker (Production)

```bash
# Single node
docker build -t sqlite-sync-core .
docker run -p 8000:8000 \
  -e SQLITE_SYNC_ENV=production \
  -e SQLITE_SYNC_SIGNING_SECRET="replace-with-32-plus-byte-random-secret" \
  -v sqlite_sync_data:/data \
  sqlite-sync-core

# Two-node Compose
SQLITE_SYNC_SIGNING_SECRET="shared-strong-secret" docker compose up --build

# Run MCP server over stdio against a Docker volume
docker run --rm -i -v sqlite_sync_data:/data sqlite-sync-core sqlite-sync mcp /data/sync_server.db
```

## MCP Server Configuration (Cursor / Claude / Antigravity / Codex)

```json
{
  "mcpServers": {
    "sqlite-sync": {
      "command": "sqlite-sync",
      "args": ["mcp", "/path/to/app.db"]
    }
  }
}
```

Available MCP tools: `sync_status`, `sync_health`, `sync_list_conflicts`, `sync_resolve_conflict`, `sync_export_bundle`, `sync_import_bundle`, `sync_snapshot`, `sync_migrate_add_column`, `sync_query_readonly`, `sync_audit_verify`, `sync_audit_export`, `sync_audit_verify_anchor`.

## Security Invariants (Do Not Break)

- Never bypass `_validate_identifier` / `_validate_target_table` in `src/sqlite_sync/import_apply/apply.py`.
- Never execute untrusted remote `sql_up` directly in `src/sqlite_sync/schema_evolution.py`.
- Keep `sync_query_readonly` in `src/sqlite_sync/mcp_server.py` strictly read-only (`mode=ro` + `PRAGMA query_only = ON` + SQL allowlist).
- Never allow `SQLITE_SYNC_ENV=production` to start with the default signing secret.
- Keep `src/sqlite_sync/ext/server/http_server.py` `ConnectionPool.close_all()` closing `_all_connections` (prevents Windows `WinError 32` leaks).
