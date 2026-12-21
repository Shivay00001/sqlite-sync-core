"""
test_production_stress.py - Real-world production verification suite.

Tests:
- High-volume 1,000-row bundle sync (INSERT, UPDATE, DELETE) + idempotent re-import
- Multi-threaded concurrent WAL writes + integrity check
- Atomic rollback safety mid-batch (no partial state left behind)
- P2P UDP discovery thread -> asyncio MultiPeerSyncManager bridge
- Per-device API key RBAC (READ_ONLY vs READ_WRITE, device binding, revoked key)
- WebSocket device_id spoofing rejection & RBAC write enforcement
- Request body size limit (413) & rate-limiter idle bucket pruning
- Flask SyncNode relay server auth & /sync/ready
"""

import asyncio
import json
import os
import tempfile
import threading
import time
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from sqlite_sync import SyncEngine
from sqlite_sync.bundle.validate import validate_bundle
from sqlite_sync.db.connection import verify_integrity
from sqlite_sync.ext.network_manager import MultiPeerSyncManager
from sqlite_sync.ext.server.auth import DeviceRole
from sqlite_sync.ext.server.http_server import create_sync_server
from sqlite_sync.ext.sync_loop import SyncLoopConfig
from sqlite_sync.network.peer_discovery import Peer, PeerStatus, create_discovery
from sqlite_sync.security import SecurityManager
from sqlite_sync.transport import server as server_mod


class TestHighVolumeAndConcurrency:
    def test_1000_row_sync_update_delete_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            b1 = os.path.join(tmpdir, "b1.bundle")
            b2 = os.path.join(tmpdir, "b2.bundle")

            schema = (
                "CREATE TABLE orders ("
                "amount REAL NOT NULL, "
                "id INTEGER PRIMARY KEY, "
                "customer TEXT NOT NULL)"
            )
            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(schema)
                    eng.enable_sync_for_table("orders")

                ea.connection.execute("BEGIN")
                ea.connection.executemany(
                    "INSERT INTO orders (amount, id, customer) VALUES (?, ?, ?)",
                    [(round(i * 1.25, 2), i, f"cust-{i}") for i in range(1, 1001)],
                )
                ea.connection.execute("COMMIT")

                assert ea.generate_bundle(id_b, b1) is not None
                validate_bundle(b1, ea.get_schema_version())
                res1 = eb.import_bundle(b1)
                assert res1.applied_count == 1000
                assert res1.conflict_count == 0
                # Double-import is strictly idempotent
                assert eb.import_bundle(b1).skipped is True

                # Bulk update 100 rows and delete 50 rows
                ea.connection.execute("BEGIN")
                ea.connection.execute("UPDATE orders SET amount = amount + 10 WHERE id <= 100")
                ea.connection.execute("DELETE FROM orders WHERE id > 950")
                ea.connection.execute("COMMIT")

                assert ea.generate_bundle(id_b, b2) is not None
                res2 = eb.import_bundle(b2)
                assert res2.applied_count == 150
                assert eb.connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 950
                assert verify_integrity(ea.connection)
                assert verify_integrity(eb.connection)

                rows_a = ea.connection.execute(
                    "SELECT id, amount, customer FROM orders ORDER BY id"
                ).fetchall()
                rows_b = eb.connection.execute(
                    "SELECT id, amount, customer FROM orders ORDER BY id"
                ).fetchall()
                assert rows_a == rows_b

    def test_concurrent_multithreaded_wal_writes_and_sync(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "wal_a.db")
            db_b = os.path.join(tmpdir, "wal_b.db")
            bundle = os.path.join(tmpdir, "wal.bundle")

            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(
                        "CREATE TABLE events (id INTEGER PRIMARY KEY, worker INTEGER, seq INTEGER)"
                    )
                    eng.enable_sync_for_table("events")

                errors: list[Exception] = []

                def writer(worker_id: int):
                    try:
                        with SyncEngine(db_a) as w_eng:
                            w_eng.initialize()
                            for seq in range(25):
                                row_id = worker_id * 1000 + seq
                                w_eng.connection.execute(
                                    "INSERT INTO events VALUES (?, ?, ?)",
                                    (row_id, worker_id, seq),
                                )
                    except Exception as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=15)

                assert not errors, f"Concurrent writer errors: {errors}"
                assert ea.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 100
                ea.generate_bundle(id_b, bundle)
                assert eb.import_bundle(bundle).applied_count == 100
                assert verify_integrity(ea.connection)
                assert verify_integrity(eb.connection)

    def test_apply_batch_rolls_back_atomically_on_failure(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "rb_a.db")
            db_b = os.path.join(tmpdir, "rb_b.db")
            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                id_a = ea.initialize()
                eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                    eng.enable_sync_for_table("items")

                ea.connection.execute("INSERT INTO items VALUES (1, 'ok')")
                ea.connection.execute("INSERT INTO items VALUES (2, 'boom')")
                ops = ea.get_new_operations()
                assert len(ops) == 2

                # Force second op to fail via reserved table name injection
                bad_op = ops[1].__class__(
                    **{**{f: getattr(ops[1], f) for f in ops[1].__slots__}, "table_name": "sync_metadata"}
                )
                with pytest.raises(Exception):
                    eb.apply_batch([ops[0], bad_op], id_a)

                # Entire batch MUST have rolled back (0 rows, 0 ops, 0 import logs)
                assert eb.connection.execute("SELECT COUNT(*) FROM items").fetchone()[0] == 0
                assert eb.connection.execute("SELECT COUNT(*) FROM sync_operations").fetchone()[0] == 0
                assert eb.connection.execute("SELECT COUNT(*) FROM sync_import_log").fetchone()[0] == 0


class TestDiscoveryThreadBridge:
    def test_discovery_callback_from_worker_thread_starts_sync_loop(self):
        """Regression test: UDPDiscovery invokes callback from a non-loop thread."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with SyncEngine(os.path.join(tmpdir, "disc.db")) as eng:
                dev_id = eng.initialize()
                discovery = create_discovery(dev_id.hex(), "Local", sync_port=9000)
                manager = MultiPeerSyncManager(
                    engine=eng,
                    discovery=discovery,
                    config=SyncLoopConfig(interval_seconds=60.0),
                )

                async def run():
                    await manager.start()
                    peer = Peer(
                        device_id="aa" * 16,
                        device_name="RemotePeer",
                        host="127.0.0.1",
                        port=9001,
                        transport="http",
                        status=PeerStatus.AVAILABLE,
                        last_seen=time.time(),
                    )
                    # Invoke callback from a separate OS thread (just like UDP listener)
                    with patch("sqlite_sync.ext.sync_loop.SyncLoop.start", return_value=None):
                        t = threading.Thread(
                            target=lambda: discovery._on_peer_discovered(peer)
                        )
                        t.start()
                        t.join(timeout=5)
                        await asyncio.sleep(0.2)
                        assert peer.device_id in manager._active_loops
                        t2 = threading.Thread(
                            target=lambda: discovery._on_peer_lost(peer)
                        )
                        t2.start()
                        t2.join(timeout=5)
                        await asyncio.sleep(0.2)
                        assert peer.device_id not in manager._active_loops
                    await manager.stop()

                asyncio.run(run())


class TestProductionAuthRBACAndLimits:
    @pytest.fixture
    def rbac_env(self):
        tmpdir = tempfile.mkdtemp()
        db_path = os.path.join(tmpdir, "srv.db")
        nonce_db = os.path.join(tmpdir, "nonces.db")
        auth_db = os.path.join(tmpdir, "auth.db")
        secret = "prod-rbac-secret"

        old = (
            server_mod.DB_PATH,
            server_mod.SIGNING_SECRET,
            server_mod.security_manager,
            server_mod.rate_limiter,
            server_mod.auth_manager,
            server_mod._auth_conn,
            server_mod.MAX_BODY_BYTES,
            dict(server_mod.app.dependency_overrides),
        )
        try:
            server_mod.DB_PATH = db_path
            server_mod.SIGNING_SECRET = secret
            server_mod.security_manager = SecurityManager(
                device_id=b"prod-srv-0000001",
                signing_key=secret.encode(),
                nonce_db_path=nonce_db,
            )
            server_mod.rate_limiter = server_mod.SlidingWindowRateLimiter(600)
            server_mod.app.dependency_overrides.clear()
            am = server_mod.init_auth_manager(auth_db)

            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)")
                eng.enable_sync_for_table("tasks")

            ro_dev = "aa" * 16
            rw_dev = "bb" * 16
            ro_creds = am.create_api_key(ro_dev, DeviceRole.READ_ONLY)
            rw_creds = am.create_api_key(rw_dev, DeviceRole.READ_WRITE)

            client = TestClient(server_mod.app)
            yield client, secret, ro_dev, ro_creds.api_key, rw_dev, rw_creds.api_key
        finally:
            if server_mod.security_manager is not old[2]:
                server_mod.security_manager.close()
            if server_mod._auth_conn is not None and server_mod._auth_conn is not old[5]:
                server_mod._auth_conn.close()
            (
                server_mod.DB_PATH,
                server_mod.SIGNING_SECRET,
                server_mod.security_manager,
                server_mod.rate_limiter,
                server_mod.auth_manager,
                server_mod._auth_conn,
                server_mod.MAX_BODY_BYTES,
                old_overrides,
            ) = old
            server_mod.app.dependency_overrides.clear()
            server_mod.app.dependency_overrides.update(old_overrides)
            import shutil
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_api_key_rbac_and_device_binding(self, rbac_env):
        client, _, ro_dev, ro_key, rw_dev, rw_key = rbac_env

        # Invalid API key -> 401
        assert client.get("/sync/conflicts", headers={"X-API-Key": "ssk_bad"}).status_code == 401

        # READ_ONLY can pull -> 200
        r_pull = client.post(
            "/sync/pull",
            json={"device_id": ro_dev, "since_vector_clock": {}},
            headers={"X-API-Key": ro_key},
        )
        assert r_pull.status_code == 200

        # READ_ONLY cannot push -> 403
        r_push_ro = client.post(
            "/sync/push",
            json={"device_id": ro_dev, "operations": []},
            headers={"X-API-Key": ro_key},
        )
        assert r_push_ro.status_code == 403

        # READ_WRITE cannot spoof another device_id -> 403
        r_spoof = client.post(
            "/sync/push",
            json={"device_id": ro_dev, "operations": []},
            headers={"X-API-Key": rw_key},
        )
        assert r_spoof.status_code == 403

        # READ_WRITE push own device -> 200
        r_ok = client.post(
            "/sync/push",
            json={"device_id": rw_dev, "operations": []},
            headers={"X-API-Key": rw_key},
        )
        assert r_ok.status_code == 200

        # Authenticated conflicts listing endpoint works
        r_conf = client.get("/sync/conflicts", headers={"X-API-Key": ro_key})
        assert r_conf.status_code == 200
        assert r_conf.json()["count"] == 0

    def test_websocket_rbac_and_device_spoofing(self, rbac_env):
        client, _, ro_dev, ro_key, rw_dev, rw_key = rbac_env

        # READ_ONLY WS client cannot push
        with client.websocket_connect("/ws/sync") as ws:
            ws.send_json({"type": "handshake", "device_id": ro_dev, "auth_token": ro_key})
            assert ws.receive_json()["type"] == "handshake_response"
            ws.send_json({"type": "push", "device_id": ro_dev, "operations": []})
            msg = ws.receive_json()
            assert msg["type"] == "error" and "Write permission" in msg["message"]

        # READ_WRITE WS client cannot spoof device_id on push
        with client.websocket_connect("/ws/sync") as ws:
            ws.send_json({"type": "handshake", "device_id": rw_dev, "auth_token": rw_key})
            assert ws.receive_json()["type"] == "handshake_response"
            ws.send_json({"type": "push", "device_id": ro_dev, "operations": []})
            msg = ws.receive_json()
            assert msg["type"] == "error" and "Device ID mismatch" in msg["message"]

    def test_body_size_limit_and_rate_limiter_pruning(self, rbac_env):
        client, _, ro_dev, ro_key, _, _ = rbac_env
        server_mod.MAX_BODY_BYTES = 128
        huge = {"device_id": ro_dev, "since_vector_clock": {"padding": "x" * 512}}
        r = client.post("/sync/pull", json=huge, headers={"X-API-Key": ro_key})
        assert r.status_code == 413

        limiter = server_mod.SlidingWindowRateLimiter(requests_per_minute=10, max_buckets=5)
        for i in range(50):
            limiter.allow(f"dev-{i}")
        assert limiter.bucket_count() <= 5

    def test_flask_relay_auth_and_readiness(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            flask_app = create_sync_server(
                db_path=os.path.join(tmpdir, "relay.db"),
                require_auth=True,
                api_keys=["secret-relay-key"],
            )
            try:
                fc = flask_app.test_client()
                assert fc.get("/sync/ready").status_code == 200
                assert fc.post("/sync/handshake", json={"device_id": "d1"}).status_code == 401
                assert (
                    fc.post(
                        "/sync/handshake",
                        json={"device_id": "d1"},
                        headers={"X-API-Key": "secret-relay-key"},
                    ).status_code
                    == 200
                )
            finally:
                flask_app.sync_server.close()
                assert flask_app.sync_server._pool._all_connections == []

    def test_http_transport_api_key_auth_and_rbac(self):
        """Real HTTPTransport with api_key/ssk_ auto-detection against live uvicorn + AuthManager."""
        import socket
        import uvicorn
        import httpx
        from sqlite_sync.transport.http_transport import HTTPTransport

        def free_port() -> int:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]

        tmpdir = tempfile.mkdtemp()
        db_path = os.path.join(tmpdir, "srv.db")
        nonce_db = os.path.join(tmpdir, "nonces.db")
        auth_db = os.path.join(tmpdir, "auth.db")
        client_db = os.path.join(tmpdir, "cli.db")
        secret = "live-api-key-secret"

        old = (
            server_mod.DB_PATH,
            server_mod.SIGNING_SECRET,
            server_mod.security_manager,
            server_mod.rate_limiter,
            server_mod.auth_manager,
            server_mod._auth_conn,
            dict(server_mod.app.dependency_overrides),
        )
        server = None
        thread = None
        try:
            server_mod.DB_PATH = db_path
            server_mod.SIGNING_SECRET = secret
            server_mod.security_manager = SecurityManager(
                device_id=b"live-srv-0000001",
                signing_key=secret.encode(),
                nonce_db_path=nonce_db,
            )
            server_mod.rate_limiter = server_mod.SlidingWindowRateLimiter(600)
            server_mod.app.dependency_overrides.clear()
            am = server_mod.init_auth_manager(auth_db)

            with SyncEngine(db_path) as s_eng:
                s_eng.initialize()
                s_eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
                s_eng.enable_sync_for_table("items")
                s_eng.connection.execute("INSERT INTO items VALUES (1, 'from-server')")

            with SyncEngine(client_db) as c_eng:
                c_id = c_eng.initialize()
                c_eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
                c_eng.enable_sync_for_table("items")
                c_eng.connection.execute("INSERT INTO items VALUES (2, 'from-client')")
                ops = c_eng.get_new_operations()

            ro_creds = am.create_api_key(c_id.hex(), DeviceRole.READ_ONLY)
            rw_creds = am.create_api_key(c_id.hex(), DeviceRole.READ_WRITE)

            port = free_port()
            config = uvicorn.Config(server_mod.app, host="127.0.0.1", port=port, log_level="warning")
            server = uvicorn.Server(config)
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            deadline = time.time() + 10.0
            while not server.started and time.time() < deadline:
                time.sleep(0.05)
            assert server.started

            base_url = f"http://127.0.0.1:{port}"

            async def run():
                # 1. READ_ONLY key passed via auth_token (auto-detected ssk_ prefix)
                ro_t = HTTPTransport(base_url, c_id, auth_token=ro_creds.api_key, timeout=5.0)
                try:
                    assert await ro_t.connect() is True
                    await ro_t.exchange_vector_clock({}, 1)
                    pulled = await ro_t.receive_operations()
                    assert len(pulled) == 1
                    with pytest.raises(httpx.HTTPStatusError) as exc_info:
                        await ro_t.send_operations(ops)
                    assert exc_info.value.response.status_code == 403
                finally:
                    await ro_t.disconnect()

                # 2. READ_WRITE key passed via explicit api_key
                rw_t = HTTPTransport(base_url, c_id, api_key=rw_creds.api_key, timeout=5.0)
                try:
                    assert await rw_t.connect() is True
                    await rw_t.exchange_vector_clock({}, 1)
                    accepted = await rw_t.send_operations(ops)
                    assert accepted == 1
                finally:
                    await rw_t.disconnect()

            asyncio.run(run())
        finally:
            if server is not None:
                server.should_exit = True
            if thread is not None:
                thread.join(timeout=5)
            if server_mod.security_manager is not old[2]:
                server_mod.security_manager.close()
            if server_mod._auth_conn is not None and server_mod._auth_conn is not old[5]:
                server_mod._auth_conn.close()
            (
                server_mod.DB_PATH,
                server_mod.SIGNING_SECRET,
                server_mod.security_manager,
                server_mod.rate_limiter,
                server_mod.auth_manager,
                server_mod._auth_conn,
                old_overrides,
            ) = old
            server_mod.app.dependency_overrides.clear()
            server_mod.app.dependency_overrides.update(old_overrides)
            import shutil
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_validate_bundle_rejects_reserved_table_and_missing_values(self):
        """Tampered bundles targeting sync_* or missing INSERT new_values fail validation."""
        import sqlite3
        from sqlite_sync.bundle.format import get_bundle_schema_sql
        from sqlite_sync.errors import BundleError
        from sqlite_sync.utils.hashing import sha256_operations
        from sqlite_sync.utils.uuid7 import generate_uuid_v7

        def build_bundle(path: str, table_name: str, op_type: str, new_values, old_values):
            conn = sqlite3.connect(path)
            for sql in get_bundle_schema_sql():
                conn.execute(sql)
            op_id = generate_uuid_v7()
            dev_id = generate_uuid_v7()
            conn.execute(
                "INSERT INTO bundle_operations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    op_id, dev_id, None, "{}", f"100:0:{dev_id.hex()}",
                    table_name, op_type, b"\x01", old_values, new_values,
                    1, 100, 0, None,
                ),
            )
            conn.execute(
                "INSERT INTO bundle_metadata VALUES (?,?,?,?,?,?)",
                (generate_uuid_v7(), dev_id, 100, 1, 1, sha256_operations([op_id])),
            )
            conn.commit()
            conn.close()

        with tempfile.TemporaryDirectory() as tmpdir:
            b_reserved = os.path.join(tmpdir, "reserved.bundle")
            build_bundle(b_reserved, "sync_metadata", "INSERT", b"\x80", None)
            with pytest.raises(BundleError) as e1:
                validate_bundle(b_reserved, 1)
            assert e1.value.reason == "invalid_table_name"

            b_missing = os.path.join(tmpdir, "missing.bundle")
            build_bundle(b_missing, "notes", "INSERT", None, None)
            with pytest.raises(BundleError) as e2:
                validate_bundle(b_missing, 1)
            assert e2.value.reason == "missing_new_values"
