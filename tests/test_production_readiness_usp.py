"""
test_production_readiness_usp.py - End-to-end verification of production hardening,
WebSocket audit auto-sealing, /sync/license, CLI license issuance, node-cap checks,
and JS/ESM SDK USP parity.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from sqlite_sync import SyncEngine, rust_backend
from sqlite_sync.cli.main import app as cli_app
from sqlite_sync.licensing import LicenseTier, issue_license_ed25519, verify_license
from sqlite_sync.transport.server import create_node_app, serialize_operation


class TestLicenseNodeLimitsAndCLI:
    def test_is_commercial_and_check_node_limit(self):
        community = verify_license(None)
        assert community.is_commercial is False
        assert community.check_node_limit(1000) is True

        seed, pub = rust_backend.ed25519_generate_keypair()
        tok = issue_license_ed25519(
            licensee="FieldOps Pvt Ltd",
            tier=LicenseTier.STARTUP,
            ed25519_seed=seed,
            license_id="lic-cap-1",
            expires_at=int(time.time()) + 3600,
            max_nodes=5,
        )
        info = verify_license(tok, public_key=pub)
        assert info.valid is True
        assert info.is_commercial is True
        assert info.check_node_limit(1) is True
        assert info.check_node_limit(5) is True
        assert info.check_node_limit(6) is False

        expired_tok = issue_license_ed25519(
            licensee="Old Co",
            tier=LicenseTier.STARTUP,
            ed25519_seed=seed,
            license_id="lic-exp-1",
            expires_at=int(time.time()) - 10,
            max_nodes=5,
        )
        expired = verify_license(expired_tok, public_key=pub)
        assert expired.valid is False
        assert expired.is_commercial is False
        assert expired.check_node_limit(1) is False

    def test_cli_issue_license_verify_and_status(self, monkeypatch):
        runner = CliRunner()
        seed, pub = rust_backend.ed25519_generate_keypair()

        with tempfile.TemporaryDirectory() as tmpdir:
            out_json = os.path.join(tmpdir, "issued.json")
            res = runner.invoke(
                cli_app,
                [
                    "issue-license",
                    "--licensee",
                    "AutoCheck Dealers India",
                    "--tier",
                    "enterprise",
                    "--days",
                    "365",
                    "--max-nodes",
                    "250",
                    "--ed25519-seed",
                    seed.hex(),
                    "--out",
                    out_json,
                ],
            )
            assert res.exit_code == 0, res.output
            issued = json.loads(open(out_json, encoding="utf-8").read())
            assert issued["tier"] == "enterprise"
            assert issued["algorithm"] == "Ed25519"
            assert issued["public_key_hex"] == pub.hex()
            assert issued["token"].startswith("SSLC2.")

            ver = runner.invoke(
                cli_app,
                ["license", "--key", issued["token"], "--pubkey", pub.hex()],
            )
            assert ver.exit_code == 0, ver.output
            ver_data = json.loads(ver.output)
            assert ver_data["valid"] is True
            assert ver_data["commercial"] is True
            assert ver_data["max_nodes"] == 250
            assert "oem_redistribution" in ver_data["features"]

            # Tampered key must exit non-zero
            bad = runner.invoke(
                cli_app,
                ["license", "--key", issued["token"][:-3] + "AAA", "--pubkey", pub.hex()],
            )
            assert bad.exit_code == 1

            # Status command displays Audit Chain & License summary
            db_path = os.path.join(tmpdir, "status.db")
            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                eng.enable_sync_for_table("items")
                eng.connection.execute("INSERT INTO items VALUES (1, 'widget')")

            monkeypatch.setenv("SQLITE_SYNC_LICENSE_KEY", issued["token"])
            monkeypatch.setenv("SQLITE_SYNC_LICENSE_PUBKEY", pub.hex())
            st = runner.invoke(cli_app, ["status", db_path])
            assert st.exit_code == 0, st.output
            assert "Audit Chain" in st.output
            assert "VALID" in st.output
            assert "enterprise" in st.output


class TestServerLicenseAndWebSocketAuditAutoSeal:
    def test_node_license_endpoint_and_ws_auto_seal_and_malformed_guard(self, monkeypatch):
        seed, pub = rust_backend.ed25519_generate_keypair()
        tok = issue_license_ed25519(
            licensee="DealerHub SaaS",
            tier=LicenseTier.STARTUP,
            ed25519_seed=seed,
            license_id="lic-ws-1",
            expires_at=int(time.time()) + 3600,
            max_nodes=100,
        )
        monkeypatch.setenv("SQLITE_SYNC_LICENSE_KEY", tok)
        monkeypatch.setenv("SQLITE_SYNC_LICENSE_PUBKEY", pub.hex())
        monkeypatch.setenv("SQLITE_SYNC_AUDIT_AUTO_SEAL", "1")

        with tempfile.TemporaryDirectory() as tmpdir:
            srv_db = os.path.join(tmpdir, "srv.db")
            cli_db = os.path.join(tmpdir, "cli.db")
            secret = "ws-audit-secret"

            with SyncEngine(srv_db) as s_eng:
                s_eng.initialize()
                s_eng.connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total INT)")
                s_eng.enable_sync_for_table("orders")

            with SyncEngine(cli_db) as c_eng:
                c_id = c_eng.initialize()
                c_eng.connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total INT)")
                c_eng.enable_sync_for_table("orders")
                c_eng.connection.execute("INSERT INTO orders VALUES (1, 499)")
                ops = c_eng.get_new_operations({})
                serialized = [serialize_operation(op) for op in ops]

            node_app = create_node_app(db_path=srv_db, signing_secret=secret, require_auth=True)
            client = TestClient(node_app)

            # /sync/license reflects active commercial license
            lic_resp = client.get("/sync/license")
            assert lic_resp.status_code == 200
            lic_json = lic_resp.json()
            assert lic_json["valid"] is True
            assert lic_json["tier"] == "startup"
            assert lic_json["commercial"] is True
            assert lic_json["max_nodes"] == 100

            with client.websocket_connect("/ws/sync") as ws:
                ws.send_json({
                    "type": "handshake",
                    "device_id": c_id.hex(),
                    "auth_token": secret,
                    "schema_version": 1,
                })
                hs = ws.receive_json()
                assert hs["type"] == "handshake_response"

                # Malformed op payload returns error JSON cleanly without dropping socket
                ws.send_json({
                    "type": "push",
                    "device_id": c_id.hex(),
                    "operations": [{"op_id": "not-hex"}],
                })
                err_msg = ws.receive_json()
                assert err_msg["type"] == "error"
                assert "Invalid operation payload" in err_msg["message"]

                # Valid WS push succeeds and auto-seals audit chain
                ws.send_json({
                    "type": "push",
                    "device_id": c_id.hex(),
                    "operations": serialized,
                })
                push_resp = ws.receive_json()
                assert push_resp["type"] == "push_response"
                assert push_resp["accepted_count"] == 1

            # Verify audit chain was already auto-sealed by WS push (newly_sealed == 0!)
            with SyncEngine(srv_db) as s_eng:
                s_eng.initialize()
                ver = s_eng.verify_audit_integrity()
                assert ver.valid is True
                assert ver.sealed_count == 1
                assert ver.unsealed_count == 0


class TestJsSdkRuntimeParity:
    def test_js_sdk_usp_methods_and_error_handling(self):
        if shutil.which("node") is None:
            pytest.skip("node not installed")

        script = """
import assert from "node:assert/strict";
import { SqliteSyncClient } from "./sdk/js/sqlite-sync-client.mjs";

const calls = [];
globalThis.fetch = async (url, init) => {
  calls.push({ url, method: init.method, headers: init.headers });
  if (url.endsWith("/sync/metrics")) {
    return new Response("sqlite_sync_up 1\\n", { status: 200 });
  }
  return new Response(JSON.stringify({ ok: true, url }), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
};

const client = new SqliteSyncClient({
  baseUrl: "http://127.0.0.1:8000/",
  deviceId: "a".repeat(32),
  apiKey: "ssk_test_123",
});

await client.health();
await client.ready();
await client.agentCard();
await client.licenseInfo();
await client.auditPubkey();
await client.auditVerify();
await client.auditExport();
const m = await client.metrics();
assert.ok(m.includes("sqlite_sync_up 1"));
assert.equal(calls.length, 8);
assert.equal(calls[0].headers["X-API-Key"], "ssk_test_123");
assert.equal(client.wsUrl(), "ws://127.0.0.1:8000/ws/sync");
console.log("JS_SDK_RUNTIME_OK");
"""
        proc = subprocess.run(
            ["node", "--input-type=module", "-e", script],
            cwd=os.path.abspath(os.path.join(os.path.dirname(__file__), "..")),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        assert "JS_SDK_RUNTIME_OK" in proc.stdout
