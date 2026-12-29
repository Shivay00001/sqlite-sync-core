# Retention & Developer UX (`RETENTION_UX.md`) — `sqlite-sync-core`

## 1. Time-to-First-Value (< 60 Seconds)

Before asking a developer or buyer to set up Docker, Meta keys, or commercial contracts, they experience a working "aha!" moment in under 60 seconds:
- **Path A (2-Minute Audit USP Demo):** `PYTHONPATH=src python3 examples/car_pdi_demo.py` — immediately generates an offline inspection DB, syncs a delta bundle to HQ, verifies an Ed25519 certificate + external anchor, simulates a rogue mechanic row edit and a rogue DBA chain rewrite, and outputs a self-contained visual HTML report (`demo_output/pdi_audit_demo.html`).
- **Path B (5-Line Python Sync):** `SyncEngine("a.db")` + `enable_sync_for_table()` + `generate_bundle()` + `import_bundle()`.
- **Path C (1-Command CLI Node):** `sqlite-sync init app.db -t tasks && sqlite-sync status app.db` shows Device ID, Vector Clock, Conflict Count, Audit Chain validity, and active License tier in one clean table.

## 2. Progressive Onboarding by Segment

1. **Evaluator / Open-Source Dev:** Starts with `pip install -e ".[dev,server]"` -> runs `car_pdi_demo.py` or `SyncEngine` -> zero account/API-key wall.
2. **Production Self-Hoster:** Steps up to `docker compose up --build` (2-node setup), enables `SQLITE_SYNC_ENV=production` + `SQLITE_SYNC_AUTH_DB_PATH` per-device RBAC keys + `sqlite-sync backup`.
3. **Commercial / Regulated Buyer:** Drops in `SQLITE_SYNC_LICENSE_KEY=SSLC2...` + `SQLITE_SYNC_LICENSE_PUBKEY=...` (verified by `sqlite-sync license` and `GET /sync/license`) with zero code changes or vendor telemetry.

## 3. Adaptable & Low-Bandwidth Ergonomics

- **Offline-First & Air-Gapped:** Works identically over LAN, intermittent HTTP/WS, or USB/sneakernet `.bundle` files.
- **Zero-Telemetry Licensing:** `SSLC2.*` Ed25519 verification requires zero internet connectivity.
- **Graceful Native Fallback:** Automatically loads `libsqlite_sync_rs.so` via `ctypes` for native speed, falling back seamlessly to CLI or pure Python (`SQLITE_SYNC_RS_DISABLED=1`) on constrained hosts.
- **Clear Error & Empty States:** `sqlite-sync status` reports `"Empty"` vector clocks cleanly; `/sync/ready` returns explicit `503` diagnostic reasons without leaking stack traces.

## 4. Ethical Habit Loop (Zero Dark Patterns)

- **Trigger:** Developer/operator needs to verify offline sync health or audit compliance before shipping or during CI/ops checks.
- **Simple Action:** Run `sqlite-sync status app.db`, `sqlite-sync audit app.db --verify`, or call `GET /sync/audit/verify` / MCP `sync_audit_verify`.
- **Meaningful Reward:** Instant cryptographic proof (`VALID`, `sealed_count/total_operations`, Ed25519 signature status, Prometheus metrics) + shareable compliance JSON.
- **User Investment:** Saved schema migrations, per-device RBAC keys, external anchor trails (`anchors.jsonl`), and standard SQLite tables with **100% zero vendor lock-in** (if a user stops using `sqlite-sync-core`, their data remains plain standard SQLite).
- **Zero Dark Patterns:** No telemetry phone-home, no silent lock-in, no artificial trial bricking, no fake urgency, and explicit open-source `AGPL-3.0` option.
