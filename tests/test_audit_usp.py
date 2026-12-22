"""
test_audit_usp.py - Tests for tamper-evident cryptographic audit ledger USP.

Verifies:
- Hash chain sealing & idempotency across trigger-captured operations
- Detection of tampered operation payloads (direct SQL UPDATE)
- Detection of deleted operations (direct SQL DELETE)
- Detection of forged chain entry hashes (direct SQL UPDATE on sync_audit_chain)
- Detection of sequence gaps (direct SQL DELETE on sync_audit_chain)
- Signed compliance certificate export & independent offline verification
- Integration across SyncEngine, FastAPI /sync/audit/*, MCP tools, and CLI
"""

import json
import os
import tempfile

from fastapi.testclient import TestClient
from typer.testing import CliRunner

from sqlite_sync import SyncEngine
from sqlite_sync.audit.integrity_chain import verify_compliance_report
from sqlite_sync.cli.main import app as cli_app
from sqlite_sync.mcp_server import SyncMCPServer
from sqlite_sync.transport.server import create_node_app


class TestTamperEvidentAuditChain:
    def test_seal_verify_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "a.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE invoices (id INTEGER PRIMARY KEY, amount REAL)")
                eng.enable_sync_for_table("invoices")
                eng.connection.execute("INSERT INTO invoices VALUES (1, 100.0)")
                eng.connection.execute("UPDATE invoices SET amount = 150.0 WHERE id = 1")
                eng.connection.execute("INSERT INTO invoices VALUES (2, 250.0)")

                assert eng.seal_audit_chain() == 3
                assert eng.seal_audit_chain() == 0  # idempotent

                res = eng.verify_audit_integrity()
                assert res.valid is True
                assert res.sealed_count == 3
                assert res.unsealed_count == 0
                assert len(res.head_hash) == 64

    def test_detects_tampered_operation_payload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "t.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amt INT)")
                eng.enable_sync_for_table("ledger")
                eng.connection.execute("INSERT INTO ledger VALUES (1, 500)")
                eng.connection.execute("INSERT INTO ledger VALUES (2, 700)")
                eng.seal_audit_chain()

                # Attacker modifies row 2's logged payload directly in SQLite
                eng.connection.execute(
                    "UPDATE sync_operations SET schema_version = 99 WHERE rowid = 2"
                )
                res = eng.verify_audit_integrity()
                assert res.valid is False
                assert res.broken_at_seq == 2
                assert res.reason == "operation_payload_tampered"

    def test_detects_deleted_chain_entry_and_forged_hash(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "d.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)")
                eng.enable_sync_for_table("items")
                eng.connection.execute("INSERT INTO items VALUES (1, 'a')")
                eng.connection.execute("INSERT INTO items VALUES (2, 'b')")
                eng.connection.execute("INSERT INTO items VALUES (3, 'c')")
                eng.seal_audit_chain()

                # Direct UPDATE is blocked by append-only SQLite trigger!
                import pytest
                import sqlite3
                with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                    eng.connection.execute(
                        "UPDATE sync_audit_chain SET entry_hash = ? WHERE seq = 2", ("f" * 64,)
                    )
                # Privileged DBA drops trigger to forge entry_hash on seq=2
                eng.connection.execute("DROP TRIGGER trg_sync_audit_chain_no_update")
                eng.connection.execute(
                    "UPDATE sync_audit_chain SET entry_hash = ? WHERE seq = 2", ("f" * 64,)
                )
                r1 = eng.verify_audit_integrity()
                assert r1.valid is False
                assert r1.broken_at_seq == 2
                assert r1.reason == "entry_hash_tampered"

            with SyncEngine(os.path.join(tmpdir, "gap.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)")
                eng.enable_sync_for_table("items")
                eng.connection.execute("INSERT INTO items VALUES (1, 'a')")
                eng.connection.execute("INSERT INTO items VALUES (2, 'b')")
                eng.seal_audit_chain()

                # Direct DELETE is blocked by append-only SQLite trigger!
                import pytest
                import sqlite3
                with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                    eng.connection.execute("DELETE FROM sync_audit_chain WHERE seq = 1")
                # Privileged DBA drops trigger and deletes middle seq=1 -> sequence gap at seq=2
                eng.connection.execute("DROP TRIGGER trg_sync_audit_chain_no_delete")
                eng.connection.execute("DELETE FROM sync_audit_chain WHERE seq = 1")
                r2 = eng.verify_audit_integrity()
                assert r2.valid is False
                assert r2.broken_at_seq == 2
                assert "sequence_gap" in r2.reason

    def test_signed_compliance_report_export_and_verify(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "r.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total INT)")
                eng.enable_sync_for_table("orders")
                eng.connection.execute("INSERT INTO orders VALUES (1, 999)")

                secret = "audit-signing-secret"
                cert = eng.export_compliance_report(signing_secret=secret)
                assert cert["format"] == "sqlite-sync-compliance-v1"
                assert cert["verification"]["valid"] is True
                assert cert["table_breakdown"] == {"orders": {"INSERT": 1}}
                assert verify_compliance_report(cert, secret) is True
                assert verify_compliance_report(cert, "wrong-secret") is False

                # Tamper exported JSON -> signature check fails
                tampered = json.loads(json.dumps(cert))
                tampered["table_breakdown"]["orders"]["INSERT"] = 42
                assert verify_compliance_report(tampered, secret) is False

    def test_http_mcp_and_cli_audit_integration(self):
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "int.db")
            out_path = os.path.join(tmpdir, "report.json")
            secret = "node-audit-secret"

            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT)")
                eng.enable_sync_for_table("logs")
                eng.connection.execute("INSERT INTO logs VALUES (1, 'boot')")

            # FastAPI node app endpoints (authenticated)
            node_app = create_node_app(
                db_path=db_path, signing_secret=secret, require_auth=True
            )
            client = TestClient(node_app)
            assert client.get("/sync/audit/verify").status_code == 401
            r_ver = client.get("/sync/audit/verify", headers={"X-API-Key": secret})
            assert r_ver.status_code == 200 and r_ver.json()["valid"] is True
            r_exp = client.get("/sync/audit/export", headers={"X-API-Key": secret})
            assert r_exp.status_code == 200
            assert verify_compliance_report(r_exp.json(), secret) is True

            # MCP tools
            mcp = SyncMCPServer(db_path)
            m_ver = mcp.handle_request({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "sync_audit_verify", "arguments": {}},
            })
            assert m_ver["result"]["isError"] is False
            assert m_ver["result"]["structuredContent"]["valid"] is True

            m_exp = mcp.handle_request({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "sync_audit_export", "arguments": {}},
            })
            assert m_exp["result"]["isError"] is False
            assert m_exp["result"]["structuredContent"]["verification"]["valid"] is True

            # CLI audit commands
            c_ver = runner.invoke(cli_app, ["audit", db_path, "--verify"])
            assert c_ver.exit_code == 0, c_ver.stdout
            c_exp = runner.invoke(
                cli_app, ["audit", db_path, "--export", out_path, "--secret", secret]
            )
            assert c_exp.exit_code == 0, c_exp.stdout
            assert verify_compliance_report(json.load(open(out_path)), secret) is True
