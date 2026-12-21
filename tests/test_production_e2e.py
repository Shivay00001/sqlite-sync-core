"""
test_production_e2e.py - Real-world production E2E verification.

Covers:
- In-process Rust C-ABI cdylib (ctypes) mode, 1,000+ op hashing, parity & fallback
- Two real unified FastAPI SyncNode instances syncing bidirectionally with auth & LWW merge
- 10,000-row bulk bundle sync + idempotency + integrity_check
- Abrupt close / uncommitted transaction rollback & CrashSafeExecutor checkpoint recovery
"""

import asyncio
import json
import os
import socket
import sqlite3
import tempfile
import time

import httpx
import pytest

from sqlite_sync import SyncEngine, rust_backend
from sqlite_sync.bundle.validate import validate_bundle
from sqlite_sync.crash_safety import CrashSafeExecutor
from sqlite_sync.db.connection import verify_integrity
from sqlite_sync.ext.node import SyncNode
from sqlite_sync.network.peer_discovery import Peer, PeerStatus
from sqlite_sync.resolution.strategies import LWWResolver
from sqlite_sync.utils.hashing import sha256_operations


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestRustCdylibInProcess:
    def test_cdylib_mode_large_batch_parity_and_fallback(self, monkeypatch):
        if not rust_backend.find_rust_library():
            if os.environ.get("SQLITE_SYNC_REQUIRE_RUST") == "1":
                pytest.fail("Expected compiled Rust cdylib (SQLITE_SYNC_REQUIRE_RUST=1)")
            pytest.skip("Rust cdylib not built in this environment")
        assert rust_backend.get_backend_mode() == "cdylib"
        info = rust_backend.rust_self_test()
        assert info is not None and info["status"] == "ok" and info["mode"] == "cdylib"

        # Hash 1,500 operation IDs in-process (above old CLI 512 cap)
        ids = [rust_backend.generate_uuid_v7() for _ in range(1500)]
        assert all(len(i) == 16 and (i[6] >> 4) == 7 and (i[8] >> 6) == 2 for i in ids)

        rust_digest = rust_backend.sha256_operations_canonical(list(reversed(ids)))
        py_digest = sha256_operations(sorted(ids))
        assert rust_digest == py_digest

        # Empty batch parity
        assert rust_backend.sha256_operations_canonical([]) == sha256_operations([])

        dev_a, dev_b = "a" * 32, "b" * 32
        vc1 = json.dumps({dev_a: 5}, sort_keys=True)
        vc2 = json.dumps({dev_b: 3}, sort_keys=True)
        merged = rust_backend.vc_merge(vc1, vc2)
        assert merged == json.dumps({dev_a: 5, dev_b: 3}, sort_keys=True)
        assert rust_backend.vc_compare(vc1, vc2) == "concurrent"
        assert rust_backend.vc_compare(merged, vc1) == "dominates"
        assert rust_backend.vc_compare(vc1, merged) == "dominated"
        assert rust_backend.vc_compare(vc1, vc1) == "equal"

        # Force pure-Python fallback
        monkeypatch.setenv("SQLITE_SYNC_RS_DISABLED", "1")
        assert rust_backend.get_backend_mode() == "python"
        assert rust_backend.sha256_operations_canonical(ids) == py_digest
        assert rust_backend.vc_merge(vc1, vc2) == merged
        assert rust_backend.vc_compare(vc1, vc2) == "concurrent"


class TestUnifiedTwoNodeSyncE2E:
    def test_two_authenticated_fastapi_sync_nodes_converge(self):
        """Two real SyncNodes (unified FastAPI stack) peer, auth, and converge offline edits."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "node_a.db")
            db_b = os.path.join(tmpdir, "node_b.db")
            port_a = _free_port()
            port_b = _free_port()
            secret = "shared-node-cluster-secret"

            for db in (db_a, db_b):
                conn = sqlite3.connect(db)
                conn.execute(
                    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, city TEXT)"
                )
                conn.commit()
                conn.close()

            async def run():
                node_a = SyncNode(
                    db_path=db_a,
                    device_name="NodeA",
                    host="127.0.0.1",
                    port=port_a,
                    enable_discovery=False,
                    sync_interval=0.5,
                    auth_token=secret,
                    conflict_resolver=LWWResolver(field_level=True),
                )
                node_b = SyncNode(
                    db_path=db_b,
                    device_name="NodeB",
                    host="127.0.0.1",
                    port=port_b,
                    enable_discovery=False,
                    sync_interval=0.5,
                    auth_token=secret,
                    conflict_resolver=LWWResolver(field_level=True),
                )
                try:
                    node_a.enable_sync_for_table("users")
                    node_b.enable_sync_for_table("users")
                    await node_a.start()
                    await node_b.start()

                    # Verify readiness & auth enforcement on unified FastAPI server
                    async with httpx.AsyncClient(timeout=5.0) as hc:
                        assert (await hc.get(f"http://127.0.0.1:{port_a}/sync/ready")).status_code == 200
                        assert (await hc.get(f"http://127.0.0.1:{port_b}/sync/ready")).status_code == 200
                        unauth = await hc.post(
                            f"http://127.0.0.1:{port_a}/sync/handshake",
                            json={"device_id": "bad", "vector_clock": {}, "schema_version": 1},
                        )
                        assert unauth.status_code == 401
                        assert (await hc.get(f"http://127.0.0.1:{port_a}/sync/metrics")).status_code == 200

                    # Initial insert on Node A
                    node_a.engine.connection.execute(
                        "INSERT INTO users (id, name, city) VALUES (1, 'Alice', 'London')"
                    )

                    # Manual peer injection (deterministic localhost test without UDP broadcast)
                    peer_b = Peer(
                        device_id=node_b.device_id.hex(),
                        device_name="NodeB",
                        host="127.0.0.1",
                        port=port_b,
                        transport="http",
                        status=PeerStatus.AVAILABLE,
                        last_seen=time.time(),
                    )
                    peer_a = Peer(
                        device_id=node_a.device_id.hex(),
                        device_name="NodeA",
                        host="127.0.0.1",
                        port=port_a,
                        transport="http",
                        status=PeerStatus.AVAILABLE,
                        last_seen=time.time(),
                    )
                    await node_a.sync_manager._on_peer_discovered(peer_b)
                    await node_b.sync_manager._on_peer_discovered(peer_a)

                    # Wait for initial insert to propagate A -> B
                    deadline = time.time() + 10.0
                    while time.time() < deadline:
                        row = node_b.engine.connection.execute(
                            "SELECT id, name, city FROM users WHERE id = 1"
                        ).fetchone()
                        if row == (1, "Alice", "London"):
                            break
                        await asyncio.sleep(0.1)
                    assert row == (1, "Alice", "London")

                    # Concurrent disjoint field updates (A updates name, B updates city)
                    node_a.engine.connection.execute(
                        "UPDATE users SET name = 'Alice-Updated' WHERE id = 1"
                    )
                    node_b.engine.connection.execute(
                        "UPDATE users SET city = 'Paris' WHERE id = 1"
                    )

                    # Wait for bidirectional field-level LWW convergence
                    deadline = time.time() + 12.0
                    row_a = row_b = None
                    while time.time() < deadline:
                        row_a = node_a.engine.connection.execute(
                            "SELECT id, name, city FROM users WHERE id = 1"
                        ).fetchone()
                        row_b = node_b.engine.connection.execute(
                            "SELECT id, name, city FROM users WHERE id = 1"
                        ).fetchone()
                        if row_a == (1, "Alice-Updated", "Paris") and row_b == row_a:
                            break
                        await asyncio.sleep(0.15)
                    assert row_a == (1, "Alice-Updated", "Paris")
                    assert row_b == (1, "Alice-Updated", "Paris")
                finally:
                    await node_a.stop()
                    await node_b.stop()
                    node_a.engine.close()
                    node_b.engine.close()

            asyncio.run(run())


class TestScaleAndCrashRecovery:
    def test_10k_row_bulk_sync_and_idempotency(self):
        """10,000 rows sync cleanly with Rust cdylib SHA-256 hashing and full integrity."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_a = os.path.join(tmpdir, "bulk_a.db")
            db_b = os.path.join(tmpdir, "bulk_b.db")
            bundle = os.path.join(tmpdir, "bulk_10k.bundle")

            with SyncEngine(db_a) as ea, SyncEngine(db_b) as eb:
                ea.initialize()
                id_b = eb.initialize()
                for eng in (ea, eb):
                    eng.connection.execute(
                        "CREATE TABLE records (id INTEGER PRIMARY KEY, val TEXT NOT NULL)"
                    )
                    eng.enable_sync_for_table("records")

                t0 = time.perf_counter()
                ea.connection.execute("BEGIN")
                ea.connection.executemany(
                    "INSERT INTO records (id, val) VALUES (?, ?)",
                    [(i, f"row-{i}") for i in range(1, 10_001)],
                )
                ea.connection.execute("COMMIT")
                assert ea.generate_bundle(id_b, bundle) is not None
                validate_bundle(bundle, ea.get_schema_version())
                res = eb.import_bundle(bundle)
                elapsed = time.perf_counter() - t0

                assert res.applied_count == 10_000
                assert res.conflict_count == 0
                assert eb.import_bundle(bundle).skipped is True
                assert eb.connection.execute("SELECT COUNT(*) FROM records").fetchone()[0] == 10_000
                assert verify_integrity(ea.connection)
                assert verify_integrity(eb.connection)
                assert elapsed < 30.0, f"10k sync took too long: {elapsed:.2f}s"

    def test_wal_rollback_and_checkpoint_recovery(self):
        """Simulate crash (uncommitted write + incomplete checkpoint) and verify clean recovery."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "crash.db")
            with SyncEngine(db_path) as eng:
                eng.initialize()
                eng.connection.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INT)")
                eng.enable_sync_for_table("accounts")
                eng.connection.execute("INSERT INTO accounts VALUES (1, 100)")

                executor = CrashSafeExecutor(eng.connection)
                cp = executor.create_checkpoint(json.dumps(eng.get_vector_clock()))
                # Begin uncommitted transaction and simulate abrupt connection drop
                eng.connection.execute("BEGIN IMMEDIATE")
                eng.connection.execute("UPDATE accounts SET balance = 999999 WHERE id = 1")
                # Do NOT commit

            # Reopen after simulated crash
            with SyncEngine(db_path) as recovered:
                assert verify_integrity(recovered.connection)
                bal = recovered.connection.execute(
                    "SELECT balance FROM accounts WHERE id = 1"
                ).fetchone()[0]
                assert bal == 100

                rec_exec = CrashSafeExecutor(recovered.connection)
                incomplete = rec_exec.get_incomplete_checkpoint()
                assert incomplete is not None and incomplete.checkpoint_id == cp.checkpoint_id
                rec_exec.complete_checkpoint(incomplete.checkpoint_id)
                assert rec_exec.get_incomplete_checkpoint() is None
