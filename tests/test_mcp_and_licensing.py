"""
test_mcp_and_licensing.py - Tests for MCP JSON-RPC 2.0 agent server,
/sync/agent-card discovery endpoint, and offline commercial licensing.
"""

import io
import json
import os
import tempfile
import time

import pytest
from fastapi.testclient import TestClient

from sqlite_sync import SyncEngine
from sqlite_sync.licensing import LicenseTier, issue_license, verify_license
from sqlite_sync.mcp_server import PROTOCOL_VERSION, SyncMCPServer
from sqlite_sync.resolution.strategies import NoOpResolver
from sqlite_sync.transport.server import app, create_node_app


class TestCommercialLicensing:
    def test_community_default_when_no_token(self):
        info = verify_license(None)
        assert info.valid is True
        assert info.tier == LicenseTier.COMMUNITY
        assert info.has_feature("mcp_server") is True
        assert info.has_feature("oem_redistribution") is False

    def test_issue_verify_startup_and_enterprise(self):
        secret = "vq-license-signing-secret"
        tok_startup = issue_license(
            licensee="Acme POS Pvt Ltd",
            tier=LicenseTier.STARTUP,
            signing_secret=secret,
            license_id="lic-001",
            expires_at=int(time.time()) + 86400,
            max_nodes=25,
        )
        assert tok_startup.startswith("SSLC.")
        info = verify_license(tok_startup, secret)
        assert info.valid is True
        assert info.tier == LicenseTier.STARTUP
        assert info.licensee == "Acme POS Pvt Ltd"
        assert info.max_nodes == 25
        assert info.has_feature("proprietary_use") is True
        assert info.has_feature("saas_no_disclosure") is True
        assert info.has_feature("oem_redistribution") is False

        tok_ent = issue_license(
            licensee="Global Retail Corp",
            tier=LicenseTier.ENTERPRISE,
            signing_secret=secret,
            license_id="lic-002",
        )
        ent_info = verify_license(tok_ent, secret)
        assert ent_info.valid is True
        assert ent_info.has_feature("oem_redistribution") is True
        assert ent_info.has_feature("priority_sla") is True

    def test_tampered_expired_and_wrong_secret_rejected(self):
        secret = "real-secret"
        tok = issue_license("Test Co", LicenseTier.STARTUP, secret, "lic-003")
        assert verify_license(tok, "wrong-secret").valid is False
        assert verify_license(tok[:-2] + "AA", secret).valid is False
        assert verify_license("GARBAGE", secret).valid is False

        expired = issue_license(
            "Old Co", LicenseTier.STARTUP, secret, "lic-004", expires_at=int(time.time()) - 10
        )
        exp_info = verify_license(expired, secret)
        assert exp_info.valid is False
        assert exp_info.reason == "expired"


class TestMCPAgentServer:
    def test_mcp_initialize_list_and_all_tools(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            bundle_path = os.path.join(tmpdir, "delta.bundle")

            with SyncEngine(db_a) as ea, SyncEngine(db_b, NoOpResolver()) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)")
                    eng.enable_sync_for_table("tasks")
                ea.connection.execute("INSERT INTO tasks VALUES (1, 'ship-v1')")

            srv = SyncMCPServer(db_a)

            # Initialize + notification (returns None)
            init_resp = srv.handle_request({"jsonrpc": "2.0", "id": 1, "method": "initialize"})
            assert init_resp["result"]["protocolVersion"] == PROTOCOL_VERSION
            assert srv.handle_request({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None

            # tools/list
            list_resp = srv.handle_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
            names = {t["name"] for t in list_resp["result"]["tools"]}
            assert {
                "sync_status",
                "sync_health",
                "sync_list_conflicts",
                "sync_resolve_conflict",
                "sync_export_bundle",
                "sync_import_bundle",
                "sync_snapshot",
                "sync_migrate_add_column",
                "sync_query_readonly",
            }.issubset(names)

            def call(name: str, args: dict | None = None) -> dict:
                resp = srv.handle_request({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": args or {}},
                })
                assert resp["result"]["isError"] is False, resp
                return resp["result"]["structuredContent"]

            st = call("sync_status")
            assert len(st["device_id"]) == 32
            assert st["license"]["tier"] == "community"

            health = call("sync_health")
            assert health["healthy"] is True

            # Read-only SELECT works
            q = call("sync_query_readonly", {"sql": "SELECT id, title FROM tasks"})
            assert q["columns"] == ["id", "title"]
            assert q["rows"] == [[1, "ship-v1"]]

            # Write / DDL / comment queries MUST fail
            for bad_sql in (
                "DELETE FROM tasks",
                "INSERT INTO tasks VALUES (9, 'x')",
                "DROP TABLE tasks",
                "SELECT 1; DROP TABLE tasks",
                "PRAGMA integrity_check",
            ):
                bad_resp = srv.handle_request({
                    "jsonrpc": "2.0",
                    "id": 100,
                    "method": "tools/call",
                    "params": {"name": "sync_query_readonly", "arguments": {"sql": bad_sql}},
                })
                assert bad_resp["result"]["isError"] is True, f"Should block: {bad_sql}"

            # Export bundle via MCP on A, import via MCP on B
            exp = call("sync_export_bundle", {"peer_device_id": id_b.hex(), "output_path": bundle_path})
            assert exp["created"] is True

            srv_b = SyncMCPServer(db_b)
            imp_resp = srv_b.handle_request({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "sync_import_bundle", "arguments": {"bundle_path": bundle_path}},
            })
            assert imp_resp["result"]["isError"] is False
            assert imp_resp["result"]["structuredContent"]["applied_count"] == 1

            # Create conflict offline & resolve via MCP
            with SyncEngine(db_a) as ea, SyncEngine(db_b, NoOpResolver()) as eb:
                ea.initialize()
                eb.initialize()
                ea.connection.execute("UPDATE tasks SET title = 'A-edit' WHERE id = 1")
                eb.connection.execute("UPDATE tasks SET title = 'B-edit' WHERE id = 1")
                ea.generate_bundle(eb.device_id, bundle_path)
                eb.import_bundle(bundle_path)

            conflicts = srv_b.handle_request({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "sync_list_conflicts", "arguments": {}},
            })["result"]["structuredContent"]
            assert conflicts["count"] == 1
            cid = conflicts["conflicts"][0]["conflict_id"]

            res_resp = srv_b.handle_request({
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": {
                    "name": "sync_resolve_conflict",
                    "arguments": {"conflict_id": cid, "resolution": "remote"},
                },
            })
            assert res_resp["result"]["isError"] is False

            # Safe additive migration & snapshot via MCP
            mig = call("sync_migrate_add_column", {
                "table_name": "tasks", "column_name": "priority", "column_type": "INTEGER", "default_value": 1
            })
            assert mig["column_name"] == "priority"
            snap = call("sync_snapshot")
            assert snap["row_count"] == 1

            # stdio loop roundtrip
            out = io.StringIO()
            srv.serve_stdio(io.StringIO(json.dumps({"jsonrpc": "2.0", "id": 7, "method": "ping"}) + "\n"), out)
            assert json.loads(out.getvalue())["result"] == {}


class TestAgentCardEndpoint:
    def test_agent_card_on_main_and_node_app(self):
        client = TestClient(app)
        resp = client.get("/sync/agent-card")
        assert resp.status_code == 200
        card = resp.json()
        assert card["name"] == "sqlite-sync-core"
        assert "mcp_server" in card["capabilities"]
        assert "license" in card
        assert "endpoints" in card

        with tempfile.TemporaryDirectory() as tmpdir:
            node_app = create_node_app(db_path=os.path.join(tmpdir, "n.db"), require_auth=True)
            nc = TestClient(node_app)
            r2 = nc.get("/sync/agent-card")
            assert r2.status_code == 200
            assert r2.json()["service"] == "sqlite-sync-node"
