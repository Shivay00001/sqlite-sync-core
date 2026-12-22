#!/usr/bin/env python3
"""
car_pdi_demo.py - 2-Minute Runnable Buyer Demo for sqlite-sync-core.

Demonstrates the complete commercial value proposition using a real Car Pre-Delivery
Inspection (PDI) workflow:
  1. Offline tablet captures 36-point PDI inspection into local SQLite (no internet).
  2. Engine seals the SHA-256 audit chain, signs an Ed25519 compliance certificate
     (public-key verifiable, zero shared secret), and writes an external anchor receipt.
  3. Delta bundle syncs offline inspection to Dealership HQ SQLite DB.
  4. Independent auditor verifies chain + Ed25519 cert + external anchor -> PASS.
  5. Attack 1: Rogue mechanic edits logged operation payload directly in SQLite
     -> CAUGHT red-handed (`operation_payload_tampered`).
  6. Attack 2: Rogue DBA deletes `sync_audit_chain` and REBUILDS a brand-new
     internally-valid SHA-256 chain from scratch -> STILL CAUGHT by external anchor
     (`anchor_hash_mismatch`).

Outputs:
  - demo_output/compliance_certificate.json
  - demo_output/anchor_receipt.jsonl
  - demo_output/pdi_audit_demo.html   (self-contained shareable demo report)

Usage:
  PYTHONPATH=src python3 examples/car_pdi_demo.py
"""

from __future__ import annotations

import html
import json
import os
import shutil
import sys
from pathlib import Path

# Allow running directly from repo root
REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from sqlite_sync import SyncEngine, rust_backend
from sqlite_sync.audit.integrity_chain import verify_anchor_receipt, verify_compliance_report


def run_demo(output_dir: Path | None = None) -> dict:
    out = output_dir or (REPO_ROOT / "demo_output")
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True, exist_ok=True)

    tablet_db = out / "tablet_bay_1.db"
    hq_db = out / "hq_server.db"
    bundle_path = out / "pdi_sync.bundle"
    anchor_path = out / "anchor_receipt.jsonl"
    cert_path = out / "compliance_certificate.json"
    html_path = out / "pdi_audit_demo.html"

    # Generate Inspector's Ed25519 keypair (powered by Rust cdylib)
    seed, pubkey = rust_backend.ed25519_generate_keypair()

    # Step 1: Offline Field Capture on Bay-1 Tablet
    with SyncEngine(str(tablet_db)) as tablet:
        tablet.initialize()
        tablet_id = tablet.device_id
        tablet.connection.execute(
            """
            CREATE TABLE pdi_inspections (
                id INTEGER PRIMARY KEY,
                vin TEXT NOT NULL,
                inspector TEXT NOT NULL,
                brake_score INTEGER NOT NULL,
                paint_score INTEGER NOT NULL,
                status TEXT NOT NULL,
                notes TEXT
            )
            """
        )
        tablet.enable_sync_for_table("pdi_inspections")
        tablet.connection.execute(
            """
            INSERT INTO pdi_inspections VALUES (
                1, 'MA3EYD32S00123456', 'Ravi Sharma', 94, 96, 'PASS',
                'Clean pre-delivery inspection. All 36 points checked offline.'
            )
            """
        )
        tablet.connection.execute(
            """
            UPDATE pdi_inspections
            SET brake_score = 92, notes = 'Front left rotor measured 21.8mm (within spec).'
            WHERE id = 1
            """
        )

        # Step 2: Seal SHA-256 Chain, Anchor Externally & Sign Ed25519 Certificate
        sealed_count = tablet.seal_audit_chain()
        anchor_receipt = tablet.anchor_audit_chain(
            anchor_path=str(anchor_path),
            ed25519_seed=seed,
        )
        certificate = tablet.export_compliance_report(
            ed25519_seed=seed,
            anchor_receipt=anchor_receipt,
        )
        cert_path.write_text(json.dumps(certificate, indent=2), encoding="utf-8")

        # Initialize HQ DB first to get its device_id
        with SyncEngine(str(hq_db)) as hq:
            hq.initialize()
            hq_id = hq.device_id
            hq.connection.execute(
                """
                CREATE TABLE pdi_inspections (
                    id INTEGER PRIMARY KEY,
                    vin TEXT NOT NULL,
                    inspector TEXT NOT NULL,
                    brake_score INTEGER NOT NULL,
                    paint_score INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    notes TEXT
                )
                """
            )
            hq.enable_sync_for_table("pdi_inspections")

        # Step 3: Export Delta Bundle from Offline Tablet -> Import into Dealership HQ
        tablet.generate_bundle(hq_id, str(bundle_path))

    with SyncEngine(str(hq_db)) as hq:
        hq.initialize()
        import_result = hq.import_bundle(str(bundle_path))
        hq_row = hq.connection.execute(
            "SELECT vin, inspector, brake_score, paint_score, status, notes FROM pdi_inspections WHERE id = 1"
        ).fetchone()

    # Step 4: Independent Third-Party Auditor Verifies (Public Key ONLY!)
    cert_valid = verify_compliance_report(certificate, public_key=pubkey)
    anchor_sig_valid = verify_anchor_receipt(anchor_receipt, public_key=pubkey)
    with SyncEngine(str(tablet_db)) as tablet:
        tablet.initialize()
        clean_anchor_check = tablet.verify_audit_anchor(
            str(anchor_path), expected_public_key=pubkey
        ).to_dict()

        # Step 5: Attack 1 — Rogue Mechanic Tampers Logged Payload Directly in SQLite
        tablet.connection.execute(
            "UPDATE sync_operations SET schema_version = 999 WHERE rowid = 2"
        )
        attack1_result = tablet.verify_audit_integrity().to_dict()

        # Step 6: Attack 2 — Rogue DBA Drops Append-Only Trigger, Deletes `sync_audit_chain` & Rebuilds Fresh Valid Chain
        tablet.connection.execute("DROP TRIGGER IF EXISTS trg_sync_audit_chain_no_delete")
        tablet.connection.execute("DELETE FROM sync_audit_chain")
        tablet.seal_audit_chain()
        attack2_internal_only = tablet.verify_audit_integrity().to_dict()
        attack2_with_anchor = tablet.verify_audit_anchor(
            str(anchor_path), expected_public_key=pubkey
        ).to_dict()

    summary = {
        "rust_backend_mode": rust_backend.get_backend_mode(),
        "tablet_device_id": tablet_id.hex(),
        "hq_device_id": hq_id.hex(),
        "public_key_hex": pubkey.hex(),
        "sealed_operations": sealed_count,
        "bundle_imported_ops": import_result.applied_count,
        "hq_synced_row": {
            "vin": hq_row[0],
            "inspector": hq_row[1],
            "brake_score": hq_row[2],
            "paint_score": hq_row[3],
            "status": hq_row[4],
            "notes": hq_row[5],
        },
        "step4_honest_audit": {
            "ed25519_cert_valid": cert_valid,
            "anchor_sig_valid": anchor_sig_valid,
            "anchor_check": clean_anchor_check,
        },
        "step5_attack1_row_tamper": attack1_result,
        "step6_attack2_full_chain_rewrite": {
            "internal_chain_alone": attack2_internal_only,
            "with_external_anchor": attack2_with_anchor,
        },
        "artifacts": {
            "html_report": str(html_path),
            "certificate_json": str(cert_path),
            "anchor_jsonl": str(anchor_path),
        },
    }

    html_path.write_text(_render_html(summary, certificate, anchor_receipt), encoding="utf-8")
    return summary


def _render_html(summary: dict, cert: dict, anchor: dict) -> str:
    row = summary["hq_synced_row"]
    a1 = summary["step5_attack1_row_tamper"]
    a2_in = summary["step6_attack2_full_chain_rewrite"]["internal_chain_alone"]
    a2_an = summary["step6_attack2_full_chain_rewrite"]["with_external_anchor"]
    clean = summary["step4_honest_audit"]["anchor_check"]

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AutoCheck PDI — Tamper-Evident Sync Audit Demo</title>
<style>
  :root {{
    --bg: #0b1020;
    --card: #131a30;
    --border: #263153;
    --text: #e8ecf7;
    --muted: #9aa7c7;
    --ok: #22c55e;
    --bad: #ef4444;
    --warn: #f59e0b;
    --accent: #60a5fa;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; padding: 28px 16px;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.5;
  }}
  .wrap {{ max-width: 860px; margin: 0 auto; }}
  h1 {{ margin: 0 0 6px; font-size: 1.6rem; }}
  .sub {{ color: var(--muted); margin: 0 0 24px; font-size: 0.95rem; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 20px; }}
  .kpi {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 14px; }}
  .kpi .label {{ color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }}
  .kpi .val {{ font-size: 1.15rem; font-weight: 700; margin-top: 4px; word-break: break-all; }}
  .card {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; margin-bottom: 16px; }}
  .step {{ display: flex; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 10px; }}
  .step h2 {{ margin: 0; font-size: 1.05rem; }}
  .badge {{ padding: 3px 10px; border-radius: 999px; font-size: 0.75rem; font-weight: 700; white-space: nowrap; }}
  .pass {{ background: rgba(34,197,94,.16); color: var(--ok); border: 1px solid rgba(34,197,94,.4); }}
  .caught {{ background: rgba(239,68,68,.16); color: var(--bad); border: 1px solid rgba(239,68,68,.4); }}
  .warn {{ background: rgba(245,158,11,.16); color: var(--warn); border: 1px solid rgba(245,158,11,.4); }}
  pre {{
    background: #0a0f1d; border: 1px solid var(--border); border-radius: 8px;
    padding: 12px; overflow-x: auto; font-size: 0.8rem; color: #cbd5f5; margin: 10px 0 0;
  }}
  .kv {{ font-size: 0.9rem; color: var(--muted); margin: 4px 0; }}
  .kv strong {{ color: var(--text); }}
  code {{ color: var(--accent); font-size: 0.85em; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>AutoCheck PDI — Tamper-Evident Offline Sync Demo</h1>
  <p class="sub">Powered by <code>sqlite-sync-core</code> · Rust C-ABI (<code>{html.escape(summary["rust_backend_mode"])}</code>) · RFC 8032 Ed25519 · External Hash Anchoring</p>

  <div class="grid">
    <div class="kpi"><div class="label">Vehicle VIN</div><div class="val">{html.escape(row["vin"])}</div></div>
    <div class="kpi"><div class="label">Brake / Paint</div><div class="val">{row["brake_score"]} / {row["paint_score"]}</div></div>
    <div class="kpi"><div class="label">Offline Ops Synced</div><div class="val">{summary["bundle_imported_ops"]} ops</div></div>
    <div class="kpi"><div class="label">Cert Algorithm</div><div class="val">Ed25519</div></div>
  </div>

  <div class="card">
    <div class="step">
      <h2>1. Offline Capture → Dealership HQ Sync</h2>
      <span class="badge pass">SYNCED</span>
    </div>
    <p class="kv">Inspector <strong>{html.escape(row["inspector"])}</strong> recorded status <strong>{html.escape(row["status"])}</strong> offline: "{html.escape(row["notes"])}"</p>
    <p class="kv">Bundle exported from tablet <code>{summary["tablet_device_id"][:16]}…</code> and imported idempotently into HQ <code>{summary["hq_device_id"][:16]}…</code>.</p>
  </div>

  <div class="card">
    <div class="step">
      <h2>2. Honest Third-Party Audit (Public Key Only)</h2>
      <span class="badge pass">VERIFIED · NO SHARED SECRET</span>
    </div>
    <p class="kv">Ed25519 Cert Valid: <strong>{summary["step4_honest_audit"]["ed25519_cert_valid"]}</strong> · Anchor Sig Valid: <strong>{summary["step4_honest_audit"]["anchor_sig_valid"]}</strong> · Anchors Checked: <strong>{clean["anchors_checked"]}</strong></p>
    <p class="kv">Head Hash: <code>{cert["verification"]["head_hash"]}</code></p>
    <p class="kv">Public Key: <code>{summary["public_key_hex"]}</code></p>
  </div>

  <div class="card">
    <div class="step">
      <h2>3. Attack 1: Direct SQLite Row Tampering</h2>
      <span class="badge caught">CAUGHT RED-HANDED</span>
    </div>
    <p class="kv">Rogue mechanic executes <code>UPDATE sync_operations SET schema_version = 999 WHERE rowid = 2</code>.</p>
    <p class="kv">Result: <strong>valid={a1["valid"]}</strong> · broken_at_seq=<strong>{a1["broken_at_seq"]}</strong> · reason=<code>{html.escape(str(a1["reason"]))}</code></p>
  </div>

  <div class="card">
    <div class="step">
      <h2>4. Attack 2: Full Hash-Chain Rewrite (Rogue DBA)</h2>
      <span class="badge caught">STOPPED BY EXTERNAL ANCHOR</span>
    </div>
    <p class="kv">Attacker runs <code>DELETE FROM sync_audit_chain</code> and rebuilds a fresh internally-valid SHA-256 chain over the altered row.</p>
    <p class="kv">Internal chain alone: <span class="badge warn">valid={a2_in["valid"]} (fooled!)</span></p>
    <p class="kv">With external anchor receipt: <strong>valid={a2_an["valid"]}</strong> · failed_anchor_seq=<strong>{a2_an["failed_anchor_seq"]}</strong> · reason=<code>{html.escape(str(a2_an["reason"]))}</code></p>
  </div>

  <div class="card">
    <div class="step"><h2>Sample External Anchor Receipt (<code>anchor_receipt.jsonl</code>)</h2></div>
    <pre>{html.escape(json.dumps(anchor, indent=2))}</pre>
  </div>
</div>
</body>
</html>
"""


def main() -> None:
    res = run_demo()
    print("=== AutoCheck PDI — Tamper-Evident Offline Sync Demo ===")
    print(f"Rust backend mode     : {res['rust_backend_mode']}")
    print(f"Synced to HQ          : {res['bundle_imported_ops']} ops | VIN {res['hq_synced_row']['vin']} | Status {res['hq_synced_row']['status']}")
    print(f"Step 4 (Honest Audit) : Ed25519 cert={res['step4_honest_audit']['ed25519_cert_valid']} | Anchor check={res['step4_honest_audit']['anchor_check']['valid']}")
    print(f"Step 5 (Row Tamper)   : valid={res['step5_attack1_row_tamper']['valid']} | seq={res['step5_attack1_row_tamper']['broken_at_seq']} | reason={res['step5_attack1_row_tamper']['reason']}")
    print(f"Step 6 (Chain Rewrite): internal_only={res['step6_attack2_full_chain_rewrite']['internal_chain_alone']['valid']} | with_anchor={res['step6_attack2_full_chain_rewrite']['with_external_anchor']['valid']} | reason={res['step6_attack2_full_chain_rewrite']['with_external_anchor']['reason']}")
    print(f"HTML Report           : {res['artifacts']['html_report']}")
    print(f"Certificate JSON      : {res['artifacts']['certificate_json']}")
    print(f"Anchor Receipt JSONL  : {res['artifacts']['anchor_jsonl']}")

    assert res["step4_honest_audit"]["ed25519_cert_valid"] is True
    assert res["step4_honest_audit"]["anchor_check"]["valid"] is True
    assert res["step5_attack1_row_tamper"]["valid"] is False
    assert res["step6_attack2_full_chain_rewrite"]["with_external_anchor"]["valid"] is False


if __name__ == "__main__":
    main()
