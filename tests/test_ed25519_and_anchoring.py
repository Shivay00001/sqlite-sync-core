"""
test_ed25519_and_anchoring.py - Tests for RFC 8032 Ed25519 signatures (Rust C-ABI),
external hash anchoring (defeating full-chain rewrites), and SSLC2 commercial licenses.
"""

from __future__ import annotations

import json
import os
import tempfile
import time

from fastapi.testclient import TestClient
from typer.testing import CliRunner

from sqlite_sync import SyncEngine, rust_backend
from sqlite_sync.audit.integrity_chain import (
    verify_anchor_receipt,
    verify_compliance_report,
)
from sqlite_sync.cli.main import app as cli_app
from sqlite_sync.licensing import LicenseTier, issue_license_ed25519, verify_license
from sqlite_sync.mcp_server import SyncMCPServer
from sqlite_sync.transport.server import create_node_app

# Official RFC 8032 Section 7.1 Test Vector 1
RFC8032_SEED = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
RFC8032_PUB = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
RFC8032_SIG_EMPTY = (
    "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
    "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
)


class TestRustEd25519:
    def test_rfc8032_vector_1_via_python_bridge(self):
        assert rust_backend.is_rust_available()
        pub = rust_backend.ed25519_public_key(RFC8032_SEED)
        assert pub.hex() == RFC8032_PUB
        sig = rust_backend.ed25519_sign(RFC8032_SEED, b"")
        assert sig.hex() == RFC8032_SIG_EMPTY
        assert rust_backend.ed25519_verify(pub, b"", sig) is True
        assert rust_backend.ed25519_verify(pub, b"tampered", sig) is False

    def test_keygen_and_reject_swapped_key(self):
        seed1, pub1 = rust_backend.ed25519_generate_keypair()
        _seed2, pub2 = rust_backend.ed25519_generate_keypair()
        msg = b"sqlite-sync-core-compliance-certificate"
        sig = rust_backend.ed25519_sign(seed1, msg)
        assert rust_backend.ed25519_verify(pub1, msg, sig) is True
        assert rust_backend.ed25519_verify(pub2, msg, sig) is False


class TestEd25519ComplianceAndAnchoring:
    def test_ed25519_certificate_verifiable_with_pubkey_only(self):
        seed, pub = rust_backend.ed25519_generate_keypair()
        _other_seed, other_pub = rust_backend.ed25519_generate_keypair()

        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "pdi.db")) as eng:
                eng.initialize()
                eng.connection.execute(
                    "CREATE TABLE inspections (id INTEGER PRIMARY KEY, vin TEXT, status TEXT)"
                )
                eng.enable_sync_for_table("inspections")
                eng.connection.execute(
                    "INSERT INTO inspections VALUES (1, 'MA3EYD32S00123456', 'PASS')"
                )

                anchor = eng.anchor_audit_chain(
                    anchor_path=os.path.join(tmpdir, "anchors.jsonl"),
                    ed25519_seed=seed,
                )
                assert verify_anchor_receipt(anchor, public_key=pub) is True
                assert verify_anchor_receipt(anchor, public_key=other_pub) is False

                cert = eng.export_compliance_report(
                    ed25519_seed=seed,
                    anchor_receipt=anchor,
                )
                assert cert["signature_alg"] == "Ed25519"
                assert cert["public_key"] == pub.hex()
                assert cert["anchor"]["head_hash"] == cert["verification"]["head_hash"]

                # Public key ONLY (no shared secret!)
                assert verify_compliance_report(cert, public_key=pub) is True
                assert verify_compliance_report(cert, public_key=other_pub) is False
                assert verify_compliance_report(cert) is False

                # Attacker cannot swap both public_key and claim trust
                swapped = json.loads(json.dumps(cert))
                swapped["public_key"] = other_pub.hex()
                assert verify_compliance_report(swapped, public_key=pub) is False

                # Tamper payload
                tampered = json.loads(json.dumps(cert))
                tampered["table_breakdown"]["inspections"]["INSERT"] = 99
                assert verify_compliance_report(tampered, public_key=pub) is False

    def test_external_anchor_defeats_full_chain_rewrite(self):
        seed, pub = rust_backend.ed25519_generate_keypair()
        posted: list[tuple[str, dict]] = []

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "ledger.db")
            anchor_file = os.path.join(tmpdir, "external_anchors.jsonl")

            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE payments (id INTEGER PRIMARY KEY, amt INT)")
                eng.enable_sync_for_table("payments")
                eng.connection.execute("INSERT INTO payments VALUES (1, 1000)")
                eng.connection.execute("INSERT INTO payments VALUES (2, 2500)")

                eng.anchor_audit_chain(
                    anchor_path=anchor_file,
                    ed25519_seed=seed,
                    webhook_url="https://anchor.example/receipt",
                    post_fn=lambda url, payload: posted.append((url, payload)),
                )
                assert len(posted) == 1
                assert posted[0][0] == "https://anchor.example/receipt"

                ok = eng.verify_audit_anchor(anchor_file, expected_public_key=pub)
                assert ok.valid is True
                assert ok.anchors_checked == 1

                # Rogue DBA attack: alters operation payload, drops append-only trigger,
                # AND wipes + rebuilds a brand-new internally-valid SHA-256 chain!
                eng.connection.execute(
                    "UPDATE sync_operations SET schema_version = 42 WHERE rowid = 1"
                )
                eng.connection.execute("DROP TRIGGER trg_sync_audit_chain_no_delete")
                eng.connection.execute("DELETE FROM sync_audit_chain")
                eng.seal_audit_chain()

                # Internal chain alone looks "valid" after full rewrite...
                assert eng.verify_audit_integrity().valid is True

                # ...but external anchor catches the forgery red-handed!
                caught = eng.verify_audit_anchor(anchor_file, expected_public_key=pub)
                assert caught.valid is False
                assert caught.failed_anchor_seq == 2
                assert caught.reason == "anchor_hash_mismatch"

                # seal_audit_chain() self-heals the append-only trigger, so direct DELETE is blocked again!
                import pytest
                import sqlite3
                with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                    eng.connection.execute("DELETE FROM sync_audit_chain WHERE seq = 2")
                # Truncating audit chain after dropping trigger also fails anchor check
                eng.connection.execute("DROP TRIGGER trg_sync_audit_chain_no_delete")
                eng.connection.execute("DELETE FROM sync_audit_chain WHERE seq = 2")
                missing = eng.verify_audit_anchor(anchor_file, expected_public_key=pub)
                assert missing.valid is False
                assert missing.reason == "anchor_seq_missing"

    def test_http_mcp_cli_ed25519_and_anchor_integration(self, monkeypatch):
        seed, pub = rust_backend.ed25519_generate_keypair()
        runner = CliRunner()

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "srv.db")
            anchor_file = os.path.join(tmpdir, "srv_anchor.jsonl")
            secret = "node-secret"

            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE records (id INTEGER PRIMARY KEY, val TEXT)")
                eng.enable_sync_for_table("records")
                eng.connection.execute("INSERT INTO records VALUES (1, 'clean')")

            monkeypatch.setenv("SQLITE_SYNC_AUDIT_ED25519_SEED", seed.hex())
            monkeypatch.setenv("SQLITE_SYNC_AUDIT_ANCHOR_FILE", anchor_file)

            node_app = create_node_app(db_path=db_path, signing_secret=secret, require_auth=True)
            client = TestClient(node_app)
            r = client.get("/sync/audit/export", headers={"X-API-Key": secret})
            assert r.status_code == 200
            cert = r.json()
            assert cert["signature_alg"] == "Ed25519"
            assert verify_compliance_report(cert, public_key=pub) is True
            assert os.path.isfile(anchor_file)

            # Public key discovery endpoint (no auth required)
            r_pk = client.get("/sync/audit/pubkey")
            assert r_pk.status_code == 200
            assert r_pk.json()["signature_alg"] == "Ed25519"
            assert r_pk.json()["public_key"] == pub.hex()
            assert r_pk.json()["ed25519_provider"] in ("cryptography", "rust_cdylib", "rust_cli")

            # Verify endpoint automatically checks configured external anchor file
            r_ver = client.get("/sync/audit/verify", headers={"X-API-Key": secret})
            assert r_ver.status_code == 200
            assert r_ver.json()["valid"] is True
            assert r_ver.json()["anchor_verification"]["anchors_checked"] == 1

            # Backup CLI creates integrity-verified hot backup
            backup_path = os.path.join(tmpdir, "srv_backup.db")
            bk = runner.invoke(cli_app, ["backup", db_path, backup_path])
            assert bk.exit_code == 0, bk.stdout
            assert json.loads(bk.stdout)["integrity_check"] == "ok"

            # Production default-secret guard enforced in create_node_app()
            import pytest
            monkeypatch.setenv("SQLITE_SYNC_ENV", "production")
            with pytest.raises(RuntimeError, match="default signing secret"):
                create_node_app(db_path=db_path)
            monkeypatch.delenv("SQLITE_SYNC_ENV", raising=False)

            # MCP anchor verification tool
            mcp = SyncMCPServer(db_path)
            m_res = mcp.handle_request({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "sync_audit_verify_anchor",
                    "arguments": {"anchor_path": anchor_file, "public_key": pub.hex()},
                },
            })
            assert m_res["result"]["isError"] is False
            assert m_res["result"]["structuredContent"]["valid"] is True

            # CLI keygen + anchor verification
            kg = runner.invoke(cli_app, ["keygen"])
            assert kg.exit_code == 0
            kg_data = json.loads(kg.stdout)
            assert len(kg_data["seed_hex"]) == 64 and len(kg_data["public_key_hex"]) == 64

            av = runner.invoke(
                cli_app,
                ["audit", db_path, "--anchor-file", anchor_file, "--pubkey", pub.hex()],
            )
            assert av.exit_code == 0, av.stdout


class TestEd25519CommercialLicense:
    def test_sslc2_asymmetric_license_roundtrip(self):
        seed, pub = rust_backend.ed25519_generate_keypair()
        _other_seed, other_pub = rust_backend.ed25519_generate_keypair()

        now = int(time.time())
        token = issue_license_ed25519(
            licensee="AutoCheck Fleet Pvt Ltd",
            tier=LicenseTier.ENTERPRISE,
            ed25519_seed=seed,
            license_id="LIC-2026-0001",
            expires_at=now + 3600,
            max_nodes=50,
        )
        assert token.startswith("SSLC2.")

        ok = verify_license(token, public_key=pub, now=now)
        assert ok.valid is True
        assert ok.tier == LicenseTier.ENTERPRISE
        assert ok.has_feature("audit_exports") is True
        assert ok.has_feature("oem_redistribution") is True

        # Wrong public key rejected
        assert verify_license(token, public_key=other_pub, now=now).reason == "invalid_signature"
        # Missing public key rejected
        assert verify_license(token, now=now).reason == "missing_verification_pubkey"
        # Expired rejected
        assert verify_license(token, public_key=pub, now=now + 7200).reason == "expired"
