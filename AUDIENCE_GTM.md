# Audience & Go-To-Market (`AUDIENCE_GTM.md`) — `sqlite-sync-core`

## 1. Ideal Customer Profiles (ICP)

### ICP 1 (Primary): Offline-First SaaS & Vertical App Founders (India & Global)
- **Who:** CTOs / Lead Engineers building POS/retail billing, field-service, clinic, fleet, or hospitality apps on SQLite / Python / Node / Electron / mobile edge.
- **Urgent Pain Point & Current Workaround:** Apps break on flaky rural/basement internet, or teams burn \$500–\$3,000+/month on cloud sync platforms—or hack brittle timestamp-based REST polling scripts that silently drop/overwrite concurrent edits.
- **Why Switch:** Drop-in atomic SQLite capture + deterministic vector-clock sync with **\$0 monthly cloud sync fees** and **no AGPL-3.0 source disclosure** via Startup Commercial (`₹24,999/yr` | `\$299/yr`).

### ICP 2 (Primary USP Buyer): Regulated Audit, Automotive PDI, Healthcare & FinTech/Supply-Chain Teams
- **Who:** Engineering & compliance leads where field inspections, invoices, cash receipts, or medical logs are captured offline and synced later.
- **Urgent Pain Point & Current Workaround:** Regulators and HQ auditors cannot trust offline mobile/tablet SQLite records because local admins or mechanics could alter rows before syncing—or rewrite local log tables.
- **Why Switch:** Built-in FIPS 180-4 SHA-256 `sync_audit_chain` + RFC 8032 Ed25519 compliance certificates + external hash anchoring catches both row tampering and full-chain DBA rewrites out of the box (`examples/car_pdi_demo.py`).

### ICP 3 (Secondary): AI-Native Tool Builders & Edge Appliance OEMs
- **Who:** Teams shipping on-prem edge boxes, industrial gateways, or local-first AI agent workflows.
- **Urgent Pain Point & Current Workaround:** Need air-gapped licensing (no internet phone-home allowed), C-ABI/Rust speed, and safe read-only MCP agent tooling over local operational databases.
- **Why Switch:** Zero-telemetry `SSLC2` Ed25519 offline licenses + `libsqlite_sync_rs.so` C-ABI + 12-tool MCP server (`sqlite-sync mcp <db_path>`).

## 2. Positioning Hook

**Ship offline-first SQLite sync with cryptographic tamper-evident audit chains in an afternoon—zero cloud sync fees, zero phone-home telemetry, and full closed-source commercial licensing.**

## 3. Target Acquisition Channels

- **GitHub & Technical SEO:** Keywords: `offline-first sqlite sync python`, `sqlite sync rust`, `tamper evident sqlite audit log`, `agpl commercial sqlite sync`, `mcp server sqlite sync`.
- **Developer Communities:** Hacker News (`Show HN` featuring the 2-minute Car-PDI DBA-rewrite attack demo), Reddit (`r/LocalFirst`, `r/Python`, `r/rust`, `r/sqlite`, `r/selfhosted`), LinkedIn/X technical teardowns.
- **Direct B2B / India SMB & SI Outreach:** WhatsApp/LinkedIn demos to POS vendors, automotive dealership SaaS providers, and field-inspection software houses in India (UPI/Razorpay + GST invoice ready).

## 4. Value Ladder

1. **Free Open Source (`AGPL-3.0`, ₹0 / \$0):** Full core, Rust `cdylib`, MCP server, 2-minute `car_pdi_demo.py`.
2. **Startup Commercial (`₹24,999/yr` | `\$299/yr`):** 1 commercial app, up to 250 sync nodes, closed-source SaaS rights (`SSLC2`).
3. **Growth Commercial (`₹64,999/yr` | `\$799/yr`):** Up to 3 apps, unlimited sync nodes (`max_nodes: null`).
4. **Enterprise / OEM (`₹1,99,000/yr+` | `\$2,499/yr+`):** OEM redistribution, priority SLA, audit export workflows, countersigned Order Form.
5. **48-Hr Integration Kickstart (`₹14,999` | `\$199` one-time):** Done-for-you staging Docker + RBAC + `SSLC2` + audit anchor setup.

## 5. Activation & North-Star Metrics

- **Primary Activation Metric:** Developer runs `examples/car_pdi_demo.py` or completes first 2-device `generate_bundle` / `import_bundle` sync within 5 minutes of cloning.
- **North-Star Metric:** Active commercial nodes / paid `SSLC2` annual licenses deployed in production (`Startup` + `Growth` + `Enterprise`).
