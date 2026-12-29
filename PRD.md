# Product Requirements Document (PRD) — `sqlite-sync-core` (v0.7.1)

**Product Classification:** Developer SDK / Library / CLI / Self-Hosted Sync Node *(exempt from 4-panel web UI per `SOFTWARE_BUILD_FRAMEWORK.md` §0; exposes lean Python/Rust/JS SDKs, CLI, FastAPI/WS node, and MCP stdio server)*  
**Owner:** VisionQuantech (`https://visionquantech.com`)  
**Release Version:** `0.7.1`

---

## 1. Problem Statement

Engineering teams building offline-first applications (POS terminals, field-service tablets, automotive pre-delivery inspection, rural clinics, fleet logistics, desktop/edge apps) face two costly choices:
1. **Build in-house:** Vector clocks, HLC, causal ordering, conflict detection/resolution, delta bundle serialization, schema evolution, and auditability require 3–6 months of senior distributed-systems engineering ($50,000–$150,000+).
2. **Rent cloud sync platforms:** Managed sync services impose recurring per-MAU/per-GB cloud costs, vendor lock-in, and cloud data-residency risks—and still fail to prove cryptographically that offline device logs were never tampered with before syncing.

## 2. Target Users & Core Jobs-to-be-Done

- **Offline-First App Developer:** Wants atomic SQLite change capture + deterministic sync across Python, JS/Node, or C/Rust without rewriting SQL queries or locking into a proprietary cloud database.
- **Compliance / Security Engineer (Regulated Edge & Enterprise):** Needs cryptographic proof (`sync_audit_chain` SHA-256 + RFC 8032 Ed25519 compliance certificates + external hash anchoring) that offline records were not altered or rewritten by a rogue local user or DBA.
- **AI Agent / Platform Builder:** Needs safe, read-only and audit-verified local/remote SQLite inspection via MCP (`sqlite-sync mcp <db_path>`) and `/sync/agent-card`.

## 3. Core Functional Scope (Verified Implemented)

1. **Atomic Trigger Capture:** SQLite triggers capture `INSERT`, `UPDATE`, and `DELETE` inside user transactions (single & composite primary keys).
2. **Deterministic Causality & Delta Bundles:** Vector clocks + HLC + UUIDv7 tie-breakers + lexicographically sorted SHA-256 operation hashes (`libsqlite_sync_rs` C-ABI + pure-Python fallback) + self-contained `.bundle` SQLite import/export.
3. **Explicit Conflict Handling:** `sync_conflicts` queue with `NoOpResolver` (manual), `LWWResolver` (row & field level, including `DELETE`), and `CustomResolver`.
4. **Hardened HTTP & WebSocket Sync Server:** FastAPI/uvicorn (`app` & isolated `create_node_app()`), per-device `X-API-Key` RBAC (`READ_ONLY`, `READ_WRITE`, `ADMIN`), HMAC-SHA256 request signing with persistent nonce replay protection, device-ID anti-spoofing, sliding-window rate limiting, body size limits, `/sync/health`, `/sync/ready`, `/sync/metrics`, `/sync/license`, `/sync/agent-card`, and `/ws/sync`.
5. **Tamper-Evident Audit USP:** Append-only `sync_audit_chain` (protected by `BEFORE UPDATE` / `BEFORE DELETE` triggers), Ed25519 compliance certificates (`export_compliance_report()`), external JSONL/webhook anchoring (`anchor_audit_chain()`, `verify_audit_anchor()`), auto-seal on HTTP & WebSocket pushes, and runnable `examples/car_pdi_demo.py`.
6. **Polyglot & Container Packaging:** Rust `rlib`/`cdylib`/CLI (`rust/sqlite-sync-rs`), zero-dependency JS/ESM SDK (`sdk/js/sqlite-sync-client.mjs`), 12-tool MCP stdio server, multi-stage `Dockerfile`, and 2-node `docker-compose.yml`.

## 4. Non-Goals (Explicitly Out of Scope)

- Hosted multi-tenant SaaS control plane or proprietary cloud storage (users self-host or embed directly).
- Automatic semantic CRDT merging for arbitrary domain business rules (explicit `NoOpResolver` / `LWWResolver` / `CustomResolver` keeps conflict semantics transparent).
- Built-in end-user billing UI or phone-home license telemetry (`SSLC2` verification is strictly offline).

## 5. Success Metrics

| Metric | Target |
|---|---|
| **Time-to-First-Value (TTFV)** | < 60 seconds (`car_pdi_demo.py` or `SyncEngine` 2-device sync) |
| **Determinism & Integrity** | 100% pass rate on Rust + Python (`SQLITE_SYNC_REQUIRE_RUST=1`) + enterprise security suites |
| **Zero-Telemetry Compliance** | 0 outbound license network calls during `verify_license()` |
| **Commercial Conversion** | AGPL-3.0 evaluators converting to Startup (₹24,999 / \$299/yr), Growth (₹64,999 / \$799/yr), or Enterprise/OEM (₹1,99,000+ / \$2,499+/yr) |

## 6. Monetization Model (Dual-License)

- **Community (`AGPL-3.0`):** Free for open-source and evaluation use.
- **Commercial (`SSLC2.*` Ed25519 Offline License):** Removes AGPL-3.0 source-disclosure requirements for closed-source apps, proprietary SaaS, and OEM redistribution (`Startup`, `Growth`, `Enterprise/OEM`, plus optional `48-Hr Integration Kickstart` DFY add-on).
