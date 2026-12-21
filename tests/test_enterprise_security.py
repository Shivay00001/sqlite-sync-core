"""
test_enterprise_security.py - Enterprise hardening & production-readiness tests.

Verifies:
- SQL injection & reserved-table mutation blocking in apply.py
- Remote migration DDL reconstruction / arbitrary SQL blocking in schema_evolution.py
- Mandatory WebSocket authentication & pre-auth rejection
- HTTP device-ID spoofing protection (403)
- HTTP pull pagination (limit & has_more)
- Readiness (/sync/ready) and Prometheus metrics (/sync/metrics) endpoints
- Sliding-window rate limiting (429 + Retry-After)
- Foreign-key-safe log compaction with parent_op_id chains
- Crash-safe nested savepoints without name collisions
- Production default-secret startup guard
"""

import asyncio
import json
import os
import tempfile
import time
import pytest
from fastapi.testclient import TestClient

from sqlite_sync import SyncEngine
from sqlite_sync.crash_safety import CrashSafeExecutor
from sqlite_sync.errors import OperationError, SchemaError, ValidationError
from sqlite_sync.import_apply.apply import apply_operation, apply_operation_raw
from sqlite_sync.log.operations import SyncOperation
from sqlite_sync.log_compaction import LogCompactor
from sqlite_sync.schema_evolution import MigrationType, SchemaManager
from sqlite_sync.security import SecurityManager
from sqlite_sync.transport import server as server_mod
from sqlite_sync.utils.msgpack_codec import pack_dict, pack_primary_key
from sqlite_sync.utils.uuid7 import generate_uuid_v7


def _make_op(table_name: str, values: dict, op_type: str = "INSERT") -> SyncOperation:
    dev = generate_uuid_v7()
    return SyncOperation(
        op_id=generate_uuid_v7(),
        device_id=dev,
        parent_op_id=None,
        vector_clock=json.dumps({dev.hex(): 1}),
        hlc=f"1000:0:{dev.hex()}",
        table_name=table_name,
        op_type=op_type,
        row_pk=pack_primary_key(1),
        old_values=None if op_type == "INSERT" else pack_dict(values),
        new_values=pack_dict(values) if op_type != "DELETE" else None,
        schema_version=1,
        created_at=1000,
        is_local=False,
        applied_at=None,
    )


class TestSQLInjectionAndReservedTables:
    def test_apply_rejects_reserved_and_malicious_table_names(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "t.db")) as eng:
                eng.initialize()
                for bad_table in (
                    "sync_operations",
                    "sync_metadata",
                    "sqlite_master",
                    "users; DROP TABLE sync_metadata; --",
                    "bad-table",
                ):
                    op = _make_op(bad_table, {"id": 1, "val": "x"})
                    with pytest.raises((OperationError, ValidationError)):
                        apply_operation(eng.connection, op)

                with pytest.raises((OperationError, ValidationError)):
                    apply_operation_raw(
                        eng.connection, "sync_metadata", pack_primary_key("k"), {"key": "k", "value": b"x"}
                    )

    def test_apply_rejects_malicious_column_names(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "t.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                op = _make_op("items", {"id": 1, "name = 'hacked'; --": "evil"})
                with pytest.raises(ValidationError):
                    apply_operation(eng.connection, op)

    def test_schema_manager_rejects_untrusted_remote_sql(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "s.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
                sm = SchemaManager(eng.connection)

                # Sneaky sql_up tries to DROP TABLE while claiming ADD_COLUMN
                malicious_add_col = {
                    "migration_id": generate_uuid_v7().hex(),
                    "version_from": 1,
                    "version_to": 2,
                    "migration_type": MigrationType.ADD_COLUMN.value,
                    "table_name": "users",
                    "column_name": "role",
                    "column_definition": "TEXT DEFAULT 'user'",
                    "sql_up": "DROP TABLE users",
                    "created_at": 1000,
                }
                applied, errors = sm.apply_remote_migrations([malicious_add_col])
                assert applied == 1 and not errors
                # Table must still exist AND only the reconstructed column added
                cols = [r[1] for r in eng.connection.execute("PRAGMA table_info(users)").fetchall()]
                assert cols == ["id", "name", "role"]

                # Unsafe column definition rejected
                bad_def = dict(malicious_add_col)
                bad_def["migration_id"] = generate_uuid_v7().hex()
                bad_def["column_definition"] = "TEXT; DROP TABLE users; --"
                with pytest.raises(SchemaError):
                    sm.apply_remote_migrations([bad_def])

                # Multi-statement CREATE TABLE rejected
                bad_table = {
                    "migration_id": generate_uuid_v7().hex(),
                    "version_from": 2,
                    "version_to": 3,
                    "migration_type": MigrationType.ADD_TABLE.value,
                    "table_name": "logs",
                    "sql_up": "CREATE TABLE logs (id INT); DROP TABLE users",
                    "created_at": 2000,
                }
                with pytest.raises(SchemaError):
                    sm.apply_remote_migrations([bad_table])


class TestCompactionAndCrashSafety:
    def test_prune_acknowledged_ops_respects_foreign_keys(self):
        """Pruning older ops in a parent_op_id chain must NOT raise FK IntegrityError."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "c.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)")
                eng.enable_sync_for_table("items")
                eng.connection.execute("INSERT INTO items VALUES (1, 'a')")
                time.sleep(0.015)
                eng.connection.execute("UPDATE items SET v = 'b' WHERE id = 1")
                time.sleep(0.015)
                eng.connection.execute("UPDATE items SET v = 'c' WHERE id = 1")

                ops = eng.connection.execute(
                    "SELECT op_id FROM sync_operations ORDER BY created_at ASC"
                ).fetchall()
                assert len(ops) == 3

                compactor = LogCompactor(eng.connection)
                compactor.record_acknowledgment(b"\x11" * 16, ops[2][0])
                removed = compactor.prune_acknowledged_ops(ops[2][0], keep_local=False)
                assert removed == 2
                # Surviving op still exists with parent_op_id cleanly nulled
                remaining = eng.connection.execute(
                    "SELECT op_id, parent_op_id FROM sync_operations"
                ).fetchall()
                assert len(remaining) == 1
                assert remaining[0][1] is None

    def test_nested_savepoints_do_not_collide(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "sp.db")) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
                executor = CrashSafeExecutor(eng.connection)
                with executor.atomic_operation():
                    eng.connection.execute("INSERT INTO kv VALUES (1, 'outer')")
                    with pytest.raises(RuntimeError):
                        with executor.atomic_operation():
                            eng.connection.execute("INSERT INTO kv VALUES (2, 'inner')")
                            raise RuntimeError("boom")
                rows = eng.connection.execute("SELECT k, v FROM kv").fetchall()
                assert rows == [(1, "outer")]


class TestEnterpriseServerControls:
    @pytest.fixture
    def isolated_client(self):
        tmpdir = tempfile.mkdtemp()
        db_path = os.path.join(tmpdir, "srv.db")
        nonce_db = os.path.join(tmpdir, "nonces.db")
        secret = "enterprise-test-secret"

        old_db = server_mod.DB_PATH
        old_secret = server_mod.SIGNING_SECRET
        old_sm = server_mod.security_manager
        old_rl = server_mod.rate_limiter
        old_overrides = dict(server_mod.app.dependency_overrides)

        server_mod.DB_PATH = db_path
        server_mod.SIGNING_SECRET = secret
        server_mod.security_manager = SecurityManager(
            device_id=b"ent-server-00001",
            signing_key=secret.encode(),
            nonce_db_path=nonce_db,
        )
        server_mod.rate_limiter = server_mod.SlidingWindowRateLimiter(600)
        server_mod.app.dependency_overrides.clear()

        with SyncEngine(db_path) as eng:
            eng.initialize()
            eng.connection.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, txt TEXT)")
            eng.enable_sync_for_table("notes")
            for i in range(5):
                eng.connection.execute("INSERT INTO notes VALUES (?, ?)", (i + 1, f"n{i+1}"))

        client = TestClient(server_mod.app)
        yield client, secret, db_path

        server_mod.security_manager.close()
        server_mod.DB_PATH = old_db
        server_mod.SIGNING_SECRET = old_secret
        server_mod.security_manager = old_sm
        server_mod.rate_limiter = old_rl
        server_mod.app.dependency_overrides.clear()
        server_mod.app.dependency_overrides.update(old_overrides)
        import shutil
        shutil.rmtree(tmpdir, ignore_errors=True)

    def _signed_headers(self, secret: str, device_id_hex: str, body: bytes) -> dict:
        sm = SecurityManager(
            device_id=bytes.fromhex(device_id_hex),
            signing_key=secret.encode(),
        )
        try:
            b = sm.sign_bundle(body)
            return {
                "Content-Type": "application/json",
                "X-Sync-Device-Id": device_id_hex,
                "X-Sync-Timestamp": str(b.timestamp),
                "X-Sync-Nonce": b.nonce.hex(),
                "X-Sync-Signature": b.signature.hex(),
            }
        finally:
            sm.close()

    def test_readiness_and_prometheus_metrics(self, isolated_client):
        client, _, _ = isolated_client
        assert client.get("/sync/health").status_code == 200
        ready = client.get("/sync/ready")
        assert ready.status_code == 200
        assert ready.json()["status"] == "ready"
        metrics = client.get("/sync/metrics")
        assert metrics.status_code == 200
        assert "sqlite_sync" in metrics.text or "# HELP" in metrics.text

    def test_pull_limit_and_spoofing_protection(self, isolated_client):
        client, secret, _ = isolated_client
        dev_a = "11" * 16
        dev_b = "22" * 16

        # Spoofed device_id in body vs X-Sync-Device-Id header -> 403
        spoof_body = json.dumps({"device_id": dev_b, "since_vector_clock": {}, "limit": 2}).encode()
        resp = client.post(
            "/sync/pull",
            content=spoof_body,
            headers=self._signed_headers(secret, dev_a, spoof_body),
        )
        assert resp.status_code == 403

        # Legitimate paginated pull returns exactly 2 ops + has_more=True
        ok_body = json.dumps({"device_id": dev_a, "since_vector_clock": {}, "limit": 2}).encode()
        resp2 = client.post(
            "/sync/pull",
            content=ok_body,
            headers=self._signed_headers(secret, dev_a, ok_body),
        )
        assert resp2.status_code == 200
        data = resp2.json()
        assert data["count"] == 2
        assert data["has_more"] is True

    def test_rate_limiting_returns_429(self, isolated_client):
        client, secret, _ = isolated_client
        server_mod.rate_limiter = server_mod.SlidingWindowRateLimiter(2)
        dev = "33" * 16
        codes = []
        for _ in range(3):
            body = json.dumps({"device_id": dev, "vector_clock": {}, "schema_version": 1}).encode()
            r = client.post(
                "/sync/handshake",
                content=body,
                headers=self._signed_headers(secret, dev, body),
            )
            codes.append(r.status_code)
        assert codes == [200, 200, 429]

    def test_websocket_rejects_missing_and_invalid_auth(self, isolated_client):
        client, secret, _ = isolated_client
        with client.websocket_connect("/ws/sync") as ws:
            ws.send_json({"type": "handshake", "device_id": "44" * 16})
            msg = ws.receive_json()
            assert msg["type"] == "error"
            assert "Authentication failed" in msg["message"]

        with client.websocket_connect("/ws/sync") as ws:
            # Pre-auth pull must be rejected
            ws.send_json({"type": "pull", "since_vector_clock": {}})
            msg = ws.receive_json()
            assert msg["type"] == "error"

        with client.websocket_connect("/ws/sync") as ws:
            ws.send_json({"type": "handshake", "device_id": "44" * 16, "auth_token": secret})
            msg = ws.receive_json()
            assert msg["type"] == "handshake_response"

    def test_production_refuses_default_secret(self, monkeypatch):
        monkeypatch.setattr(server_mod, "SYNC_ENV", "production")
        monkeypatch.setattr(server_mod, "SIGNING_SECRET", "change-me-in-production")

        async def _enter():
            async with server_mod.lifespan(server_mod.app):
                pass

        with pytest.raises(RuntimeError, match="default SQLITE_SYNC_SIGNING_SECRET"):
            asyncio.run(_enter())
