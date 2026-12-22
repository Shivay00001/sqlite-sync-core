"""
rust_backend.py - In-process Rust C-ABI bridge (+ CLI & Python fallbacks).

Priority order:
1. In-process shared library (`libsqlite_sync_rs.{so,dylib}` / `sqlite_sync_rs.dll`)
   via `ctypes` — zero subprocess overhead, safe across arbitrary batch sizes.
2. CLI binary (`sqlite-sync-rs`) via subprocess (if `SQLITE_SYNC_RS_BIN` or `PATH`).
3. Pure-Python fallback (always works with zero native dependencies).

Set `SQLITE_SYNC_RS_DISABLED=1` to force the pure-Python backend.
"""

from __future__ import annotations

import ctypes
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Iterable

from sqlite_sync.log.vector_clock import (
    merge_vector_clocks,
    parse_vector_clock,
    vector_clock_dominates,
)
from sqlite_sync.utils.hashing import sha256_operations
from sqlite_sync.utils.uuid7 import generate_uuid_v7 as _py_generate_uuid_v7

_COMPARE_MAP = {0: "equal", 1: "dominates", 2: "dominated", 3: "concurrent"}
_LIB_CACHE: dict[str, ctypes.CDLL | None] = {}


def _is_disabled() -> bool:
    return os.environ.get("SQLITE_SYNC_RS_DISABLED", "").lower() in ("1", "true", "yes")


def _lib_filenames() -> tuple[str, ...]:
    if sys.platform == "darwin":
        return ("libsqlite_sync_rs.dylib", "libsqlite_sync_rs.so")
    if sys.platform == "win32":
        return ("sqlite_sync_rs.dll", "libsqlite_sync_rs.dll")
    return ("libsqlite_sync_rs.so",)


def find_rust_library() -> str | None:
    """Locate the compiled Rust `cdylib` shared library if present."""
    if _is_disabled():
        return None

    env_lib = os.environ.get("SQLITE_SYNC_RS_LIB")
    if env_lib:
        return env_lib if os.path.isfile(env_lib) else None

    # If caller explicitly points SQLITE_SYNC_RS_BIN to a nonexistent path, respect that
    env_bin = os.environ.get("SQLITE_SYNC_RS_BIN")
    if env_bin and not (os.path.isfile(env_bin) and os.access(env_bin, os.X_OK)):
        return None

    candidates: list[Path] = []
    repo_root = Path(__file__).resolve().parents[2]
    for profile in ("release", "debug"):
        for fname in _lib_filenames():
            candidates.append(repo_root / "rust" / "sqlite-sync-rs" / "target" / profile / fname)
    for sys_dir in (Path("/usr/local/lib"), Path("/usr/lib")):
        for fname in _lib_filenames():
            candidates.append(sys_dir / fname)

    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return None


def _load_cdll() -> ctypes.CDLL | None:
    lib_path = find_rust_library()
    if not lib_path:
        return None
    if lib_path in _LIB_CACHE:
        return _LIB_CACHE[lib_path]
    try:
        lib = ctypes.CDLL(lib_path)
        lib.ssrs_uuid_v7.argtypes = [ctypes.c_void_p]
        lib.ssrs_uuid_v7.restype = ctypes.c_int

        lib.ssrs_sha256_ops.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
        lib.ssrs_sha256_ops.restype = ctypes.c_int

        lib.ssrs_vc_merge.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
        lib.ssrs_vc_merge.restype = ctypes.c_void_p

        lib.ssrs_vc_compare.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
        lib.ssrs_vc_compare.restype = ctypes.c_int

        lib.ssrs_free_string.argtypes = [ctypes.c_void_p]
        lib.ssrs_free_string.restype = None

        if hasattr(lib, "ssrs_ed25519_pubkey"):
            lib.ssrs_ed25519_pubkey.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
            lib.ssrs_ed25519_pubkey.restype = ctypes.c_int

            lib.ssrs_ed25519_sign.argtypes = [
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_void_p,
            ]
            lib.ssrs_ed25519_sign.restype = ctypes.c_int

            lib.ssrs_ed25519_verify.argtypes = [
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_void_p,
            ]
            lib.ssrs_ed25519_verify.restype = ctypes.c_int

        _LIB_CACHE[lib_path] = lib
        return lib
    except OSError:
        _LIB_CACHE[lib_path] = None
        return None


def find_rust_binary() -> str | None:
    """Return the path to `sqlite-sync-rs` CLI binary if available, else None."""
    if _is_disabled():
        return None

    env_bin = os.environ.get("SQLITE_SYNC_RS_BIN")
    if env_bin:
        return env_bin if (os.path.isfile(env_bin) and os.access(env_bin, os.X_OK)) else None

    bin_name = "sqlite-sync-rs.exe" if sys.platform == "win32" else "sqlite-sync-rs"
    path_bin = shutil.which(bin_name) or shutil.which("sqlite-sync-rs")
    if path_bin:
        return path_bin

    repo_root = Path(__file__).resolve().parents[2]
    for profile in ("release", "debug"):
        candidate = repo_root / "rust" / "sqlite-sync-rs" / "target" / profile / bin_name
        if candidate.is_file() and (sys.platform == "win32" or os.access(candidate, os.X_OK)):
            return str(candidate)

    return None


def get_backend_mode() -> str:
    """Return active backend mode: 'cdylib', 'cli', or 'python'."""
    if _load_cdll() is not None:
        return "cdylib"
    if find_rust_binary() is not None:
        return "cli"
    return "python"


def is_rust_available() -> bool:
    """Return True if either the in-process Rust library or CLI binary is available."""
    return _load_cdll() is not None or find_rust_binary() is not None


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
    """Verify the Rust backend via CLI self-test (or in-process cdylib smoke test)."""
    out = _run_rust(["self-test"])
    if out and out.startswith("OK "):
        return {
            "status": "ok",
            "mode": get_backend_mode(),
            "raw": out,
            "binary": find_rust_binary() or "",
            "library": find_rust_library() or "",
        }
    lib = _load_cdll()
    if lib is not None:
        uid = generate_uuid_v7()
        digest = sha256_operations_canonical([uid])
        return {
            "status": "ok",
            "mode": "cdylib",
            "raw": f"OK uuid7={uid.hex()} hash={digest.hex()}",
            "binary": "",
            "library": find_rust_library() or "",
        }
    return None


def generate_uuid_v7() -> bytes:
    """Generate a 16-byte UUIDv7 (Rust cdylib → CLI → Python)."""
    lib = _load_cdll()
    if lib is not None:
        buf = ctypes.create_string_buffer(16)
        if lib.ssrs_uuid_v7(buf) == 0:
            return buf.raw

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
    """Compute canonical SHA-256 over sorted 16-byte op_ids (Rust cdylib → CLI → Python)."""
    id_list = list(op_ids)
    if all(len(oid) == 16 for oid in id_list):
        lib = _load_cdll()
        if lib is not None:
            packed = b"".join(id_list)
            out_buf = ctypes.create_string_buffer(32)
            if lib.ssrs_sha256_ops(packed if packed else None, len(id_list), out_buf) == 0:
                return out_buf.raw

        if len(id_list) <= 512:
            out = _run_rust(["hash-ops", *(oid.hex() for oid in id_list)])
            if out and len(out) == 64:
                try:
                    return bytes.fromhex(out)
                except ValueError:
                    pass
    return sha256_operations(sorted(id_list))


def vc_merge(vc1_json: str, vc2_json: str) -> str:
    """Merge two canonical vector clock JSON strings (Rust cdylib → CLI → Python)."""
    lib = _load_cdll()
    if lib is not None:
        ptr = lib.ssrs_vc_merge(vc1_json.encode("utf-8"), vc2_json.encode("utf-8"))
        if ptr:
            try:
                return ctypes.cast(ptr, ctypes.c_char_p).value.decode("utf-8")
            finally:
                lib.ssrs_free_string(ptr)

    out = _run_rust(["vc-merge", vc1_json, vc2_json])
    if out and out.startswith("{"):
        return out
    return merge_vector_clocks(vc1_json, vc2_json)


def vc_compare(vc1_json: str, vc2_json: str) -> str:
    """Compare two vector clocks: 'equal', 'dominates', 'dominated', or 'concurrent'."""
    lib = _load_cdll()
    if lib is not None:
        code = lib.ssrs_vc_compare(vc1_json.encode("utf-8"), vc2_json.encode("utf-8"))
        if code in _COMPARE_MAP:
            return _COMPARE_MAP[code]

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


def _normalize_bytes(val: bytes | str, expected_len: int, name: str) -> bytes:
    raw = bytes.fromhex(val) if isinstance(val, str) else bytes(val)
    if len(raw) != expected_len:
        raise ValueError(f"{name} must be {expected_len} bytes, got {len(raw)}")
    return raw


def _prefer_rust_ed25519() -> bool:
    return os.environ.get("SQLITE_SYNC_PREFER_RUST_ED25519", "").lower() in ("1", "true", "yes")


def _has_cryptography_ed25519() -> bool:
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: F401
        return True
    except ImportError:
        return False


def get_ed25519_provider() -> str:
    """
    Return the active Ed25519 implementation:
    - 'cryptography': audited, constant-time OpenSSL/Rust backend (preferred when installed)
    - 'rust_cdylib': zero-dependency in-process Rust RFC 8032 implementation
    - 'rust_cli': zero-dependency Rust CLI subprocess
    - 'unavailable': neither backend available
    """
    if not _prefer_rust_ed25519() and _has_cryptography_ed25519():
        return "cryptography"
    lib = _load_cdll()
    if lib is not None and hasattr(lib, "ssrs_ed25519_pubkey"):
        return "rust_cdylib"
    if find_rust_binary() is not None:
        return "rust_cli"
    if _has_cryptography_ed25519():
        return "cryptography"
    return "unavailable"


def ed25519_generate_keypair() -> tuple[bytes, bytes]:
    """Generate a random RFC 8032 Ed25519 `(seed_32, public_key_32)` keypair."""
    seed = os.urandom(32)
    return seed, ed25519_public_key(seed)


def ed25519_public_key(seed_32: bytes | str) -> bytes:
    """
    Derive a 32-byte compressed Ed25519 public key from a 32-byte seed.

    Prefers audited constant-time `cryptography` when installed (unless
    `SQLITE_SYNC_PREFER_RUST_ED25519=1`), falling back to Rust `cdylib` / CLI.
    """
    seed = _normalize_bytes(seed_32, 32, "Ed25519 seed")
    if not _prefer_rust_ed25519() and _has_cryptography_ed25519():
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        pk = Ed25519PrivateKey.from_private_bytes(seed).public_key()
        return pk.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

    lib = _load_cdll()
    if lib is not None and hasattr(lib, "ssrs_ed25519_pubkey"):
        out = ctypes.create_string_buffer(32)
        if lib.ssrs_ed25519_pubkey(seed, out) == 0:
            return out.raw

    out_hex = _run_rust(["ed25519-pubkey", seed.hex()])
    if out_hex and len(out_hex) == 64:
        return bytes.fromhex(out_hex)

    if _has_cryptography_ed25519():
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        pk = Ed25519PrivateKey.from_private_bytes(seed).public_key()
        return pk.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )
    raise RuntimeError(
        "Ed25519 requires compiled sqlite-sync-rs library/CLI or the `cryptography` package."
    )


def ed25519_sign(seed_32: bytes | str, message: bytes) -> bytes:
    """
    Sign `message` using RFC 8032 Ed25519, returning a 64-byte signature.

    Prefers audited constant-time `cryptography` when installed (unless
    `SQLITE_SYNC_PREFER_RUST_ED25519=1`), falling back to Rust `cdylib` / CLI.
    """
    seed = _normalize_bytes(seed_32, 32, "Ed25519 seed")
    msg = bytes(message)
    if not _prefer_rust_ed25519() and _has_cryptography_ed25519():
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        return Ed25519PrivateKey.from_private_bytes(seed).sign(msg)

    lib = _load_cdll()
    if lib is not None and hasattr(lib, "ssrs_ed25519_sign"):
        out = ctypes.create_string_buffer(64)
        msg_ptr = msg if msg else ctypes.c_char_p(b"")
        if lib.ssrs_ed25519_sign(seed, msg_ptr, len(msg), out) == 0:
            return out.raw

    out_hex = _run_rust(["ed25519-sign", seed.hex(), msg.hex()])
    if out_hex and len(out_hex) == 128:
        return bytes.fromhex(out_hex)

    if _has_cryptography_ed25519():
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        return Ed25519PrivateKey.from_private_bytes(seed).sign(msg)
    raise RuntimeError(
        "Ed25519 requires compiled sqlite-sync-rs library/CLI or the `cryptography` package."
    )


def ed25519_verify(public_key_32: bytes | str, message: bytes, signature_64: bytes | str) -> bool:
    """
    Strictly verify an RFC 8032 Ed25519 signature.

    Prefers audited constant-time `cryptography` when installed (unless
    `SQLITE_SYNC_PREFER_RUST_ED25519=1`), falling back to Rust `cdylib` / CLI.
    """
    try:
        pk = _normalize_bytes(public_key_32, 32, "Ed25519 public key")
        sig = _normalize_bytes(signature_64, 64, "Ed25519 signature")
    except ValueError:
        return False
    msg = bytes(message)

    if not _prefer_rust_ed25519() and _has_cryptography_ed25519():
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

        try:
            Ed25519PublicKey.from_public_bytes(pk).verify(sig, msg)
            return True
        except InvalidSignature:
            return False

    lib = _load_cdll()
    if lib is not None and hasattr(lib, "ssrs_ed25519_verify"):
        msg_ptr = msg if msg else ctypes.c_char_p(b"")
        return lib.ssrs_ed25519_verify(pk, msg_ptr, len(msg), sig) == 0

    binary = find_rust_binary()
    if binary:
        try:
            res = subprocess.run(
                [binary, "ed25519-verify", pk.hex(), msg.hex(), sig.hex()],
                capture_output=True,
                text=True,
                timeout=5.0,
            )
            return res.returncode == 0 and res.stdout.strip() == "valid"
        except (OSError, subprocess.SubprocessError):
            pass

    if _has_cryptography_ed25519():
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

        try:
            Ed25519PublicKey.from_public_bytes(pk).verify(sig, msg)
            return True
        except InvalidSignature:
            return False
    raise RuntimeError(
        "Ed25519 requires compiled sqlite-sync-rs library/CLI or the `cryptography` package."
    )
