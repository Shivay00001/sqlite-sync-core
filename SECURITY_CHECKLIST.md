# Security & Production Release Gate Checklist (`SECURITY_CHECKLIST.md`) — `sqlite-sync-core` (v0.7.1)

**Gate Standard:** `SOFTWARE_BUILD_FRAMEWORK.md` §4 & OWASP API Security Top 10  
**Last Audited:** 2026-12-29

## 1. Security Checklist Verification

- [x] **Authentication & Anti-Spoofing (API2):** Per-device `X-API-Key` (`ssk_*` hashed lookup via `AuthManager`) OR HMAC-SHA256 request signing (`X-Sync-*`) with persistent nonce replay protection (`sync_nonces.db`). Device-ID binding enforced on HTTP `/sync/push`, `/sync/pull`, and WebSocket `/ws/sync` (returns `403` / WS error on mismatch).
- [x] **RBAC Authorization (API1 / API5):** `READ_ONLY`, `READ_WRITE`, and `ADMIN` roles enforced server-side on both HTTP and WebSocket endpoints (`READ_ONLY` blocked from push and conflict resolution with `403` / error).
- [x] **Rate Limiting & Resource Caps (API4):** Thread-safe `SlidingWindowRateLimiter` with bounded bucket pruning (`SQLITE_SYNC_RATE_LIMIT_RPM`, returns `429` + `Retry-After`), `MAX_BODY_BYTES` middleware (`413`), `MAX_BUNDLE_OPERATIONS`, and `MAX_PULL_LIMIT` (`10_000`).
- [x] **SQL Injection & Schema Hardening (API8):** Strict identifier allowlisting and reserved-table blocking in `src/sqlite_sync/import_apply/apply.py`; remote schema migrations reconstruct safe DDL rather than executing untrusted `sql_up` (`src/sqlite_sync/schema_evolution.py`); MCP `sync_query_readonly` opens SQLite in `mode=ro` with `PRAGMA query_only = ON` and SQL statement allowlist.
- [x] **Secrets Management:** Signing secrets, Ed25519 seeds, and `SSLC2` license keys read exclusively from environment variables or explicit CLI options; `SQLITE_SYNC_ENV=production` refuses startup with the default `change-me-in-production` secret.
- [x] **Sanitized Errors:** Global FastAPI exception handlers return generic `500 Internal Server Error` / `Internal Sync Error` without stack traces or internal file paths.
- [x] **Tamper-Evident Audit Integrity:** `sync_audit_chain` protected by append-only SQLite triggers (`BEFORE UPDATE`, `BEFORE DELETE`), FIPS 180-4 SHA-256 chaining, RFC 8032 Ed25519 compliance certificates, and external JSONL/webhook hash anchoring; auto-sealed on both HTTP and WebSocket pushes when enabled.
- [x] **Zero-Telemetry Offline Licensing:** `SSLC2.*` Ed25519 and `SSLC.*` HMAC tokens verified 100% locally in `src/sqlite_sync/licensing.py`.
- [x] **Backup & Recovery Verified:** `sqlite-sync backup` uses SQLite online backup API + `PRAGMA integrity_check` + atomic `os.replace()`; restore/rollback steps documented in `README.md` and `TRD.md`.
- [x] **Zero Blocker Markers:** Static scan confirmed zero `FIXME: MOCK`, `FAKE_DATA`, or `NOT_IMPLEMENTED` markers in `src/`, `rust/`, and `sdk/`.

## 2. Automated Verification Evidence

- **Rust Core (`cargo test` & `sqlite-sync-rs self-test`):** 18/18 unit & RFC 8032 Ed25519 FFI tests passing.
- **Python Suite (`SQLITE_SYNC_REQUIRE_RUST=1 pytest tests/ -v`):** 97/97 tests passing (unit, determinism, idempotency, SQL injection/enterprise security, Ed25519 + external anchoring, 10k-row bulk/WAL recovery, RBAC/WebSocket, MCP, CLI `issue-license` + `status`, JS SDK runtime).
- **Enterprise Module Suite (`python test_enterprise.py`):** 8/8 passing.
- **Car-PDI Buyer Demo (`PYTHONPATH=src python3 examples/car_pdi_demo.py`):** Passing in `cdylib` mode; catches both row tampering and full-chain DBA rewrites.
- **JS/ESM SDK (`node --check sdk/js/sqlite-sync-client.mjs` + runtime test):** Passing.

**Release Gate Verdict:** `PASS_PUBLIC_READY`
