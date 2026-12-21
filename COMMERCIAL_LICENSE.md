# VisionQuantech Commercial License Agreement — `sqlite-sync-core`

> **Template Notice:** This agreement describes the dual-license commercial terms offered by VisionQuantech for `sqlite-sync-core`. Have qualified legal counsel review and countersign final order forms before executing enterprise contracts.

**Licensor:** VisionQuantech, India (`https://visionquantech.com`)  
**Software:** `sqlite-sync-core` (Python package, `rust/sqlite-sync-rs` binary & C-ABI `cdylib`, `sdk/js` client SDK, Docker artifacts)

---

## 1. Dual-Licensing Model

`sqlite-sync-core` is distributed under a dual license:

1. **Community Edition (AGPL-3.0):** Free for open-source and non-commercial use under the GNU Affero General Public License v3.0 (see [LICENSE](LICENSE)). Network/SaaS usage requires publishing source code under AGPL-3.0.
2. **Commercial License (This Agreement):** Grants the right to embed, modify, host as closed-source SaaS, or redistribute `sqlite-sync-core` in proprietary products **without** AGPL-3.0 source-disclosure obligations.

## 2. Commercial Tiers

| Tier | Intended For | Key Rights & Entitlements |
|---|---|---|
| **Community (`community`)** | Open-source, personal, evaluation | AGPL-3.0; full core sync, delta bundles, HTTP/WS server, MCP agent server, Rust `cdylib`, Docker |
| **Startup Commercial (`startup`)** | Closed-source apps & SaaS products | Proprietary embedding, SaaS without source disclosure, per-device API-key RBAC, email support |
| **Enterprise / OEM (`enterprise`)** | Multi-product orgs, appliance & edge OEMs | Unlimited/negotiated OEM redistribution, priority SLA support, architectural integration guidance, audit export tooling |

Contact VisionQuantech for current annual/OEM pricing and executed Order Forms: `https://visionquantech.com`.

## 3. Offline License Keys (`SSLC.*`)

Commercial deployments receive an offline HMAC-SHA256 signed license token (`SQLITE_SYNC_LICENSE_KEY`) verified locally by `sqlite_sync.licensing` with **zero phone-home telemetry**:

- Format: `SSLC.<base64url(json_payload)>.<base64url(hmac_sha256_signature)>`
- Verifies tier, licensee, expiry timestamp, node cap metadata, and feature flags locally.
- Community/AGPL-3.0 mode runs without any license key.

## 4. Grant of License & Restrictions

Subject to payment of applicable fees listed on an executed Order Form, Licensor grants Licensee a non-exclusive, worldwide, non-transferable license to use, modify, and integrate the Software into Licensee's proprietary products for the term specified in the Order Form.

Licensee may **not** resell the standalone Software as a competing database synchronization SDK without explicit OEM authorization in the Order Form.

## 5. Intellectual Property & Ownership

All right, title, and interest in `sqlite-sync-core` remain with VisionQuantech. Licensee retains 100% ownership of Licensee's application code, schemas, and synced data.

## 6. Warranty Disclaimer & Limitation of Liability

Except as expressly stated in an executed Order Form or SLA addendum, the Software is provided "AS IS" without warranty of any kind. Licensor's aggregate liability shall not exceed the license fees paid in the twelve (12) months preceding a claim.

## 7. Termination

Failure to comply with material terms (including non-payment) terminates the commercial license upon 30 days' written notice if uncured. Upon termination, Licensee must cease proprietary distribution or transition to full AGPL-3.0 compliance.
