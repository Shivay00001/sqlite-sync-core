"""
rust_backend.py - Optional Rust backend bridge for sqlite-sync-core.

Locates the compiled `sqlite-sync-rs` binary (via `SQLITE_SYNC_RS_BIN`, `PATH`,
or the repository's `rust/sqlite-sync-rs/target/release/` directory) and
delegates supported primitives to it, with automatic pure-Python fallback.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Iterable

from sqlite_sync.log.vector_clock import (
    merge_vector_clocks,
    parse_vector_clock,
    vector_clock_dominates,
)
from sqlite_sync.utils.hashing import sha256_operations
from sqlite_sync.utils.uuid7 import generate_uuid_v7 as _py_generate_uuid_v7


def find_rust_binary() -> str | None:
    """Return the path to `sqlite-sync-rs` if available, else None."""
    env_bin = os.environ.get("SQLITE_SYNC_RS_BIN")
    if env_bin:
        return env_bin if (os.path.isfile(env_bin) and os.access(env_bin, os.X_OK)) else None

    path_bin = shutil.which("sqlite-sync-rs")
    if path_bin:
        return path_bin

    # Repo-relative dev/release build location
    repo_root = Path(__file__).resolve().parents[2]
    for profile in ("release", "debug"):
        candidate = repo_root / "rust" / "sqlite-sync-rs" / "target" / profile / "sqlite-sync-rs"
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)

    return None


def is_rust_available() -> bool:
    """Return True if the `sqlite-sync-rs` executable is discoverable."""
    return find_rust_binary() is not None


def _run_rust(args: list[str], timeout: float = 5.0) -> str | None:
    binary = find_rust_binary()
    if not binary:
        return None
    try:
        res = subprocess.run(
            [binary, *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return res.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def rust_self_test() -> dict[str, str] | None:
    """Run `sqlite-sync-rs self-test` and parse its output, or None if unavailable."""
    out = _run_rust(["self-test"])
    if not out or not out.startswith("OK "):
        return None
    return {"status": "ok", "raw": out, "binary": find_rust_binary() or ""}


def generate_uuid_v7() -> bytes:
    """Generate a 16-byte UUIDv7 via Rust if available, else pure Python."""
    out = _run_rust(["uuid7"])
    if out and len(out) == 32:
        try:
            raw = bytes.fromhex(out)
            if len(raw) == 16:
                return raw
        except ValueError:
            pass
    return _py_generate_uuid_v7()


def sha256_operations_canonical(op_ids: Iterable[bytes]) -> bytes:
    """Compute canonical SHA-256 over sorted 16-byte op_ids (Rust with Python fallback)."""
    id_list = list(op_ids)
    # Use Rust when binary is available and argument list stays well below ARG_MAX
    if len(id_list) <= 512 and all(len(oid) == 16 for oid in id_list):
        out = _run_rust(["hash-ops", *(oid.hex() for oid in id_list)])
        if out and len(out) == 64:
            try:
                return bytes.fromhex(out)
            except ValueError:
                pass
    return sha256_operations(sorted(id_list))


def vc_merge(vc1_json: str, vc2_json: str) -> str:
    """Merge two canonical vector clock JSON strings (Rust with Python fallback)."""
    out = _run_rust(["vc-merge", vc1_json, vc2_json])
    if out and out.startswith("{"):
        return out
    return merge_vector_clocks(vc1_json, vc2_json)


def vc_compare(vc1_json: str, vc2_json: str) -> str:
    """Compare two vector clocks: 'equal', 'dominates', 'dominated', or 'concurrent'."""
    out = _run_rust(["vc-compare", vc1_json, vc2_json])
    if out in ("equal", "dominates", "dominated", "concurrent"):
        return out

    vc1 = parse_vector_clock(vc1_json)
    vc2 = parse_vector_clock(vc2_json)
    if vc1 == vc2:
        return "equal"
    if vector_clock_dominates(vc1, vc2):
        return "dominates"
    if vector_clock_dominates(vc2, vc1):
        return "dominated"
    return "concurrent"
