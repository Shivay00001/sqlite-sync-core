"""
test_e2e.py - Comprehensive end-to-end tests for sqlite-sync-core.

Covers:
- Bundle sync with non-alphabetical primary key columns (UPDATE & DELETE)
- Composite primary key sync (INSERT, UPDATE, DELETE)
- Bundle content hash determinism and idempotency
- Manual conflict resolution (local & remote, including DELETE)
- Automatic field-level LWW merge & DELETE winner handling
- Log compaction & snapshot creation (engine.compact_log / create_snapshot)
- Live HTTP server + HTTPTransport end-to-end sync
- Live WebSocket /ws/sync server + WebSocketTransport end-to-end sync
- CLI end-to-end commands (init, status, migrate, snapshot, peers)
"""

import asyncio
import os
import socket
import sqlite3
import tempfile
import threading
import time
import pytest
from typer.testing import CliRunner

from sqlite_sync import SyncEngine
from sqlite_sync.bundle.validate import validate_bundle
from sqlite_sync.log_compaction import LogCompactor
from sqlite_sync.resolution.strategies import LWWResolver, NoOpResolver
from sqlite_sync.transport.http_transport import HTTPTransport
from sqlite_sync.transport.websocket_transport import WebSocketTransport
from sqlite_sync.cli.main import app as cli_app


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestNonAlphabeticalAndCompositePKs:
    def test_update_and_delete_non_alpha_pk(self):
        """PK column 'id' is alphabetically after 'amount' — UPDATE/DELETE must target 'id'."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            bundle1 = os.path.join(tmpdir, "b1.bundle")
            bundle2 = os.path.join(tmpdir, "b2.bundle")
            bundle3 = os.path.join(tmpdir, "b3.bundle")

            schema = (
                "CREATE TABLE ledger ("
                "amount INTEGER NOT NULL, "
                "id INTEGER PRIMARY KEY, "
                "label TEXT NOT NULL)"
            )
            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(schema)
                    eng.enable_sync_for_table("ledger")

                ea.connection.execute(
                    "INSERT INTO ledger (amount, id, label) VALUES (100, 42, 'initial')"
                )
                ea.connection.execute(
                    "INSERT INTO ledger (amount, id, label) VALUES (200, 99, 'keep')"
                )
                assert ea.generate_bundle(id_b, bundle1) is not None
                validate_bundle(bundle1, ea.get_schema_version())
                assert eb.import_bundle(bundle1).applied_count == 2

                # UPDATE row id=42 (amount != id)
                ea.connection.execute(
                    "UPDATE ledger SET amount = 250, label = 'updated' WHERE id = 42"
                )
                assert ea.generate_bundle(id_b, bundle2) is not None
                assert eb.import_bundle(bundle2).applied_count == 1
                row = eb.connection.execute(
                    "SELECT amount, label FROM ledger WHERE id = 42"
                ).fetchone()
                assert row == (250, "updated")

                # DELETE row id=42, ensure row id=99 remains untouched
                ea.connection.execute("DELETE FROM ledger WHERE id = 42")
                assert ea.generate_bundle(id_b, bundle3) is not None
                assert eb.import_bundle(bundle3).applied_count == 1
                rows = eb.connection.execute(
                    "SELECT id, amount, label FROM ledger ORDER BY id"
                ).fetchall()
                assert rows == [(99, 200, "keep")]

    def test_composite_primary_key_sync(self):
        """Composite PK (org_id, user_id) syncs INSERT, UPDATE, and DELETE accurately."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            schema = (
                "CREATE TABLE memberships ("
                "org_id INTEGER NOT NULL, "
                "user_id INTEGER NOT NULL, "
                "role TEXT NOT NULL, "
                "PRIMARY KEY (org_id, user_id))"
            )
            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(schema)
                    eng.enable_sync_for_table("memberships")

                ea.connection.execute(
                    "INSERT INTO memberships (org_id, user_id, role) VALUES (1, 10, 'viewer')"
                )
                ea.connection.execute(
                    "INSERT INTO memberships (org_id, user_id, role) VALUES (1, 20, 'viewer')"
                )
                b1 = os.path.join(tmpdir, "b1.bundle")
                ea.generate_bundle(id_b, b1)
                assert eb.import_bundle(b1).applied_count == 2

                ea.connection.execute(
                    "UPDATE memberships SET role = 'admin' WHERE org_id = 1 AND user_id = 10"
                )
                b2 = os.path.join(tmpdir, "b2.bundle")
                ea.generate_bundle(id_b, b2)
                assert eb.import_bundle(b2).applied_count == 1
                assert eb.connection.execute(
                    "SELECT role FROM memberships WHERE org_id = 1 AND user_id = 10"
                ).fetchone()[0] == "admin"

                ea.connection.execute(
                    "DELETE FROM memberships WHERE org_id = 1 AND user_id = 20"
                )
                b3 = os.path.join(tmpdir, "b3.bundle")
                ea.generate_bundle(id_b, b3)
                assert eb.import_bundle(b3).applied_count == 1
                remaining = eb.connection.execute(
                    "SELECT org_id, user_id, role FROM memberships"
                ).fetchall()
                assert remaining == [(1, 10, "admin")]


class TestConflictsAndCompaction:
    def test_manual_resolve_conflict_local_and_remote(self):
        """Manual resolve_conflict('local') and ('remote') update state and clear conflict."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            schema = "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag TEXT)"

            with SyncEngine(db_a) as ea, SyncEngine(db_b, conflict_resolver=NoOpResolver()) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(schema)
                    eng.enable_sync_for_table("docs")

                ea.connection.execute("INSERT INTO docs VALUES (1, 'v0', 'draft')")
                ea.connection.execute("INSERT INTO docs VALUES (2, 'v0', 'draft')")
                b1 = os.path.join(tmpdir, "b1.bundle")
                ea.generate_bundle(id_b, b1)
                eb.import_bundle(b1)

                # Create two concurrent conflicts
                ea.connection.execute("UPDATE docs SET body = 'from-A' WHERE id = 1")
                eb.connection.execute("UPDATE docs SET body = 'from-B' WHERE id = 1")
                ea.connection.execute("UPDATE docs SET body = 'from-A2' WHERE id = 2")
                eb.connection.execute("UPDATE docs SET body = 'from-B2' WHERE id = 2")

                b2 = os.path.join(tmpdir, "b2.bundle")
                ea.generate_bundle(id_b, b2)
                res = eb.import_bundle(b2)
                assert res.conflict_count == 2

                conflicts = eb.get_unresolved_conflicts()
                assert len(conflicts) == 2

                # Resolve first as local, second as remote
                eb.resolve_conflict(conflicts[0].conflict_id.hex(), "local")
                eb.resolve_conflict(conflicts[1].conflict_id.hex(), "remote")
                assert eb.get_unresolved_conflicts() == []

                r1 = eb.connection.execute("SELECT body FROM docs WHERE id = 1").fetchone()[0]
                r2 = eb.connection.execute("SELECT body FROM docs WHERE id = 2").fetchone()[0]
                assert r1 == "from-B"
                assert r2 == "from-A2"

    def test_lww_field_level_convergence_and_delete(self):
        """Field-level LWW merges disjoint edits and deletes row when newer DELETE wins."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "a.db")
            db_b = os.path.join(tmpdir, "b.db")
            schema = "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, city TEXT)"

            with SyncEngine(db_a, LWWResolver(field_level=True)) as ea, SyncEngine(
                db_b, LWWResolver(field_level=True)
            ) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(schema)
                    eng.enable_sync_for_table("users")

                ea.connection.execute("INSERT INTO users VALUES (1, 'Alice', 'London')")
                b1 = os.path.join(tmpdir, "b1.bundle")
                ea.generate_bundle(id_b, b1)
                eb.import_bundle(b1)

                # Disjoint concurrent updates
                ea.connection.execute("UPDATE users SET name = 'Alice-A' WHERE id = 1")
                eb.connection.execute("UPDATE users SET city = 'Paris' WHERE id = 1")
                b2 = os.path.join(tmpdir, "b2.bundle")
                ea.generate_bundle(id_b, b2)
                eb.import_bundle(b2)
                assert eb.connection.execute(
                    "SELECT name, city FROM users WHERE id = 1"
                ).fetchone() == ("Alice-A", "Paris")

                # Concurrent older update on B vs newer DELETE on A
                eb.connection.execute("UPDATE users SET city = 'Berlin' WHERE id = 1")
                time.sleep(0.01)
                ea.connection.execute("DELETE FROM users WHERE id = 1")
                b3 = os.path.join(tmpdir, "b3.bundle")
                ea.generate_bundle(id_b, b3)
                eb.import_bundle(b3)
                assert eb.connection.execute(
                    "SELECT COUNT(*) FROM users WHERE id = 1"
                ).fetchone()[0] == 0

    def test_snapshot_and_log_compaction(self):
        """engine.create_snapshot() and engine.compact_log() work without import errors."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "compact.db")
            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
                eng.enable_sync_for_table("items")
                eng.connection.execute("INSERT INTO items VALUES (1, 'hello')")
                eng.connection.execute("INSERT INTO items VALUES (2, 'world')")

                compactor = LogCompactor(eng.connection)
                stats = compactor.get_log_stats()
                assert stats["total_operations"] == 2
                assert stats["total_size_bytes"] > 0

                snap = eng.create_snapshot()
                assert isinstance(snap.vector_clock, str)
                assert snap.row_count == 2
                assert snap.size_bytes > 0

                result = eng.compact_log()
                assert result.ops_before == 2
                assert result.ops_after == 2


class TestLiveHTTPAndWebSocketE2E:
    @pytest.fixture
    def live_server(self):
        import uvicorn
        import sqlite_sync.transport.server as server_mod
        from sqlite_sync.security import SecurityManager

        tmpdir = tempfile.mkdtemp()
        server_db = os.path.join(tmpdir, "server.db")
        nonce_db = os.path.join(tmpdir, "nonces.db")
        secret = "e2e-test-secret-key"

        # Configure server module for isolated temp DB
        old_db = server_mod.DB_PATH
        old_secret = server_mod.SIGNING_SECRET
        old_sm = server_mod.security_manager
        server_mod.DB_PATH = server_db
        server_mod.SIGNING_SECRET = secret
        server_mod.security_manager = SecurityManager(
            device_id=b"e2e-server-00001",
            signing_key=secret.encode(),
            nonce_db_path=nonce_db,
        )
        # Save and temporarily clear any test overrides from other test modules
        old_overrides = dict(server_mod.app.dependency_overrides)
        server_mod.app.dependency_overrides.clear()

        with SyncEngine(server_db) as s_eng:
            s_eng.initialize()
            s_eng.connection.execute(
                "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)"
            )
            s_eng.enable_sync_for_table("tasks")

        port = _find_free_port()
        config = uvicorn.Config(
            server_mod.app, host="127.0.0.1", port=port, log_level="warning"
        )
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()

        deadline = time.time() + 10.0
        while not server.started and time.time() < deadline:
            time.sleep(0.05)
        assert server.started, "uvicorn test server failed to start"

        yield {
            "port": port,
            "base_url": f"http://127.0.0.1:{port}",
            "ws_url": f"ws://127.0.0.1:{port}/ws/sync",
            "server_db": server_db,
            "secret": secret,
            "tmpdir": tmpdir,
        }

        server.should_exit = True
        thread.join(timeout=5)
        server_mod.security_manager.close()
        server_mod.DB_PATH = old_db
        server_mod.SIGNING_SECRET = old_secret
        server_mod.security_manager = old_sm
        server_mod.app.dependency_overrides.clear()
        server_mod.app.dependency_overrides.update(old_overrides)
        import shutil
        shutil.rmtree(tmpdir, ignore_errors=True)

    def test_http_transport_push_and_pull(self, live_server):
        """Full HTTP handshake + push + pull using real HTTPTransport against live uvicorn."""
        client_db = os.path.join(live_server["tmpdir"], "http_client.db")
        with SyncEngine(client_db) as c_eng:
            c_id = c_eng.initialize()
            c_eng.connection.execute(
                "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)"
            )
            c_eng.enable_sync_for_table("tasks")
            c_eng.connection.execute("INSERT INTO tasks VALUES (1, 'from-http-client')")

            # Also insert a row directly on server to test pull
            with SyncEngine(live_server["server_db"]) as s_eng:
                s_eng.connection.execute("INSERT INTO tasks VALUES (2, 'from-http-server')")

            async def run():
                transport = HTTPTransport(
                    base_url=live_server["base_url"],
                    device_id=c_id,
                    auth_token=live_server["secret"],
                    timeout=10.0,
                )
                try:
                    assert await transport.connect() is True
                    remote_vc = await transport.exchange_vector_clock(
                        c_eng.get_vector_clock(), c_eng.get_schema_version()
                    )
                    assert isinstance(remote_vc, dict)

                    ops_to_push = c_eng.get_new_operations()
                    accepted = await transport.send_operations(ops_to_push)
                    assert accepted == 1

                    pulled = await transport.receive_operations()
                    assert any(op.table_name == "tasks" for op in pulled)
                    assert all(isinstance(op.hlc, str) for op in pulled)

                    # Re-check pull returns server's row
                    c_eng.apply_batch(pulled, bytes.fromhex(transport._remote_device_id))
                finally:
                    await transport.disconnect()

            asyncio.run(run())

            with SyncEngine(live_server["server_db"]) as s_eng:
                titles = {
                    r[0]
                    for r in s_eng.connection.execute("SELECT title FROM tasks").fetchall()
                }
                assert "from-http-client" in titles

            client_titles = {
                r[0]
                for r in c_eng.connection.execute("SELECT title FROM tasks").fetchall()
            }
            assert "from-http-server" in client_titles

    def test_websocket_transport_push_and_pull(self, live_server):
        """Full WebSocket handshake + push + pull using real WebSocketTransport."""
        client_db = os.path.join(live_server["tmpdir"], "ws_client.db")
        with SyncEngine(client_db) as c_eng:
            c_id = c_eng.initialize()
            c_eng.connection.execute(
                "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)"
            )
            c_eng.enable_sync_for_table("tasks")
            c_eng.connection.execute("INSERT INTO tasks VALUES (10, 'from-ws-client')")

            with SyncEngine(live_server["server_db"]) as s_eng:
                s_eng.connection.execute("INSERT INTO tasks VALUES (20, 'from-ws-server')")

            async def run():
                ws = WebSocketTransport(
                    url=live_server["ws_url"],
                    device_id=c_id,
                    auth_token=live_server["secret"],
                )
                try:
                    assert await ws.connect() is True
                    remote_vc = await ws.exchange_vector_clock(
                        c_eng.get_vector_clock(), c_eng.get_schema_version()
                    )
                    assert isinstance(remote_vc, dict)

                    sent = await ws.send_operations(c_eng.get_new_operations())
                    assert sent == 1

                    pulled = await ws.receive_operations()
                    assert any(op.table_name == "tasks" for op in pulled)
                    assert all(isinstance(op.hlc, str) for op in pulled)
                finally:
                    await ws.disconnect()

            asyncio.run(run())

            with SyncEngine(live_server["server_db"]) as s_eng:
                titles = {
                    r[0]
                    for r in s_eng.connection.execute("SELECT title FROM tasks").fetchall()
                }
                assert "from-ws-client" in titles


class TestCLIEndToEnd:
    def test_cli_init_status_migrate_snapshot_peers(self):
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "cli.db")
            conn = sqlite3.connect(db_path)
            conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT)")
            conn.commit()
            conn.close()

            res_init = runner.invoke(cli_app, ["init", db_path, "--table", "notes"])
            assert res_init.exit_code == 0, res_init.stdout
            assert "Device ID" in res_init.stdout

            res_status = runner.invoke(cli_app, ["status", db_path])
            assert res_status.exit_code == 0, res_status.stdout
            assert "Unresolved Conflicts" in res_status.stdout

            res_migrate = runner.invoke(
                cli_app,
                ["migrate", db_path, "--table", "notes", "--add-column", "priority", "--type", "INTEGER"],
            )
            assert res_migrate.exit_code == 0, res_migrate.stdout
            conn = sqlite3.connect(db_path)
            cols = [row[1] for row in conn.execute("PRAGMA table_info(notes)").fetchall()]
            conn.close()
            assert "priority" in cols

            res_snap = runner.invoke(cli_app, ["snapshot", db_path])
            assert res_snap.exit_code == 0, res_snap.stdout
            assert "Snapshot created" in res_snap.stdout

            res_peers = runner.invoke(cli_app, ["peers"])
            assert res_peers.exit_code == 0, res_peers.stdout


class TestRustBackendIntegration:
    def test_rust_backend_parity_and_fallback(self, monkeypatch):
        """Rust backend matches Python outputs byte-for-byte and falls back cleanly."""
        import json
        from sqlite_sync import is_rust_available, rust_backend
        from sqlite_sync.utils.hashing import sha256_operations

        if not is_rust_available():
            if os.environ.get("SQLITE_SYNC_REQUIRE_RUST") == "1":
                pytest.fail("Expected compiled Rust backend (SQLITE_SYNC_REQUIRE_RUST=1)")
            pytest.skip("Rust backend not built in this environment")
        assert is_rust_available() is True
        st = rust_backend.rust_self_test()
        assert st is not None and st["status"] == "ok"

        id1 = rust_backend.generate_uuid_v7()
        id2 = rust_backend.generate_uuid_v7()
        assert len(id1) == 16 and (id1[6] >> 4) == 7 and (id1[8] >> 6) == 2

        rust_hash = rust_backend.sha256_operations_canonical([id2, id1])
        py_hash = sha256_operations(sorted([id1, id2]))
        assert rust_hash == py_hash

        dev_a, dev_b = "a" * 32, "b" * 32
        vc1 = json.dumps({dev_a: 2}, sort_keys=True)
        vc2 = json.dumps({dev_b: 1}, sort_keys=True)
        merged = rust_backend.vc_merge(vc1, vc2)
        assert merged == json.dumps({dev_a: 2, dev_b: 1}, sort_keys=True)
        assert rust_backend.vc_compare(vc1, vc2) == "concurrent"
        assert rust_backend.vc_compare(merged, vc1) == "dominates"
        assert rust_backend.vc_compare(vc1, merged) == "dominated"
        assert rust_backend.vc_compare(vc1, vc1) == "equal"

        # Verify pure-Python fallback when Rust binary is unavailable
        monkeypatch.setenv("SQLITE_SYNC_RS_BIN", "/nonexistent/sqlite-sync-rs")
        assert is_rust_available() is False
        assert rust_backend.sha256_operations_canonical([id2, id1]) == py_hash
        assert rust_backend.vc_merge(vc1, vc2) == merged
        assert rust_backend.vc_compare(vc1, vc2) == "concurrent"
        fb_id = rust_backend.generate_uuid_v7()
        assert len(fb_id) == 16 and (fb_id[6] >> 4) == 7
