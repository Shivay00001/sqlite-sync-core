"""
integrity_chain.py - Tamper-evident cryptographic audit ledger for sqlite-sync-core.

USP for regulated & commercial deployments (finance/POS, healthcare, PDI,
field logistics, legal): proves that offline SQLite operations captured across
disconnected devices were NEVER silently modified, reordered, or deleted.

Uses:
- Standard FIPS 180-4 SHA-256 hash chaining (length-prefixed canonical payloads)
- Asymmetric RFC 8032 Ed25519 signing (verify with public key only; zero shared secret)
- External hash anchoring (append-only JSONL receipts + optional webhook hook)
  to defeat even full-database chain rewrites by a privileged attacker
- Backward-compatible HMAC-SHA256 signing for legacy shared-secret setups
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from sqlite_sync import rust_backend

GENESIS_HASH = "0" * 64

AUDIT_CHAIN_SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_audit_chain (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id BLOB NOT NULL UNIQUE CHECK(length(op_id) = 16),
    device_id BLOB NOT NULL CHECK(length(device_id) = 16),
    table_name TEXT NOT NULL,
    op_type TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    payload_hash TEXT NOT NULL CHECK(length(payload_hash) = 64),
    prev_hash TEXT NOT NULL CHECK(length(prev_hash) = 64),
    entry_hash TEXT NOT NULL CHECK(length(entry_hash) = 64),
    sealed_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_chain_op_id ON sync_audit_chain(op_id);

CREATE TABLE IF NOT EXISTS sync_audit_anchors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    seq INTEGER NOT NULL,
    head_hash TEXT NOT NULL CHECK(length(head_hash) = 64),
    device_id TEXT NOT NULL,
    anchored_at INTEGER NOT NULL,
    anchor_target TEXT NOT NULL,
    signature_alg TEXT,
    public_key TEXT,
    signature TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_anchors_seq ON sync_audit_anchors(seq);

CREATE TRIGGER IF NOT EXISTS trg_sync_audit_chain_no_update
BEFORE UPDATE ON sync_audit_chain
BEGIN
    SELECT RAISE(ABORT, 'sync_audit_chain is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_sync_audit_chain_no_delete
BEFORE DELETE ON sync_audit_chain
BEGIN
    SELECT RAISE(ABORT, 'sync_audit_chain is append-only');
END;
"""


@dataclass(frozen=True)
class AuditVerificationResult:
    valid: bool
    sealed_count: int
    total_operations: int
    unsealed_count: int
    head_hash: str
    broken_at_seq: int | None = None
    reason: str = "ok"

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "sealed_count": self.sealed_count,
            "total_operations": self.total_operations,
            "unsealed_count": self.unsealed_count,
            "head_hash": self.head_hash,
            "broken_at_seq": self.broken_at_seq,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class AnchorVerificationResult:
    valid: bool
    chain_result: AuditVerificationResult
    anchors_checked: int
    failed_anchor_seq: int | None = None
    reason: str = "ok"

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "anchors_checked": self.anchors_checked,
            "failed_anchor_seq": self.failed_anchor_seq,
            "reason": self.reason,
            "chain": self.chain_result.to_dict(),
        }


def _canonical_json_bytes(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _normalize_key_bytes(key: bytes | str, expected_len: int, name: str) -> bytes:
    raw = bytes.fromhex(key) if isinstance(key, str) else bytes(key)
    if len(raw) != expected_len:
        raise ValueError(f"{name} must be {expected_len} bytes, got {len(raw)}")
    return raw


def create_anchor_receipt(
    seq: int,
    head_hash: str,
    device_id_hex: str,
    ed25519_seed: bytes | str | None = None,
    anchored_at: int | None = None,
) -> dict[str, Any]:
    """Create a canonical external hash anchor receipt (optionally Ed25519-signed)."""
    receipt: dict[str, Any] = {
        "format": "sqlite-sync-anchor-v1",
        "device_id": device_id_hex,
        "seq": int(seq),
        "head_hash": str(head_hash),
        "anchored_at": int(time.time()) if anchored_at is None else int(anchored_at),
    }
    if ed25519_seed is not None:
        seed_bytes = _normalize_key_bytes(ed25519_seed, 32, "Ed25519 seed")
        pub_hex = rust_backend.ed25519_public_key(seed_bytes).hex()
        sig_hex = rust_backend.ed25519_sign(seed_bytes, _canonical_json_bytes(receipt)).hex()
        receipt["signature_alg"] = "Ed25519"
        receipt["public_key"] = pub_hex
        receipt["signature"] = sig_hex
    return receipt


def verify_anchor_receipt(
    receipt: dict[str, Any],
    public_key: bytes | str | None = None,
) -> bool:
    """Verify the Ed25519 signature on an external anchor receipt."""
    if receipt.get("format") != "sqlite-sync-anchor-v1":
        return False
    sig = receipt.get("signature")
    if not sig:
        return public_key is None
    if receipt.get("signature_alg") != "Ed25519":
        return False
    key_to_use = public_key if public_key is not None else receipt.get("public_key")
    if not key_to_use:
        return False
    if public_key is not None and receipt.get("public_key"):
        expected_hex = _normalize_key_bytes(public_key, 32, "Ed25519 public key").hex()
        if not hmac.compare_digest(expected_hex, str(receipt["public_key"]).lower()):
            return False
    unsigned = {
        k: v
        for k, v in receipt.items()
        if k not in ("signature", "signature_alg", "public_key")
    }
    return rust_backend.ed25519_verify(key_to_use, _canonical_json_bytes(unsigned), str(sig))


def load_anchor_receipts(anchor_receipt_or_path: dict[str, Any] | str | Path) -> list[dict[str, Any]]:
    """Load one or more anchor receipts from a dict, JSON file, or append-only JSONL file."""
    if isinstance(anchor_receipt_or_path, dict):
        return [anchor_receipt_or_path]
    path = Path(anchor_receipt_or_path)
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("{"):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return [parsed]
        except json.JSONDecodeError:
            pass
    receipts: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            receipts.append(json.loads(line))
    return receipts


def _default_anchor_post(url: str, receipt: dict[str, Any]) -> None:
    req = urllib.request.Request(
        url,
        data=_canonical_json_bytes(receipt),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        if resp.status >= 400:
            raise RuntimeError(f"Anchor webhook returned HTTP {resp.status}")


def _to_bytes(val: Any) -> bytes:
    if val is None:
        return b""
    if isinstance(val, memoryview):
        return bytes(val)
    if isinstance(val, bytes):
        return val
    return str(val).encode("utf-8")


def compute_payload_hash(
    op_id: Any,
    device_id: Any,
    vector_clock: str,
    hlc: str,
    table_name: str,
    op_type: str,
    row_pk: Any,
    old_values: Any,
    new_values: Any,
    schema_version: int,
    created_at: int,
) -> str:
    """Compute canonical length-prefixed SHA-256 digest of a sync operation."""
    h = hashlib.sha256()
    fields = (
        _to_bytes(op_id),
        _to_bytes(device_id),
        _to_bytes(vector_clock),
        _to_bytes(hlc),
        _to_bytes(table_name),
        _to_bytes(op_type),
        _to_bytes(row_pk),
        _to_bytes(old_values),
        _to_bytes(new_values),
        str(schema_version).encode("ascii"),
        str(created_at).encode("ascii"),
    )
    for field in fields:
        h.update(len(field).to_bytes(4, "big"))
        h.update(field)
    return h.hexdigest()


def compute_entry_hash(
    seq: int,
    prev_hash: str,
    payload_hash: str,
    op_id_hex: str,
    table_name: str,
    op_type: str,
    created_at: int,
) -> str:
    """Compute the chain link digest binding this entry to the previous entry."""
    canonical = f"{seq}|{prev_hash}|{payload_hash}|{op_id_hex}|{table_name}|{op_type}|{created_at}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class AuditChainManager:
    """Manages sealing, verifying, and exporting tamper-evident audit chains."""

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn
        self._conn.executescript(AUDIT_CHAIN_SCHEMA)

    def _get_head(self) -> tuple[int, str]:
        row = self._conn.execute(
            "SELECT seq, entry_hash FROM sync_audit_chain ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if row is None:
            return 0, GENESIS_HASH
        return int(row[0]), str(row[1])

    def seal_pending_operations(self) -> int:
        """
        Idempotently append all unsealed `sync_operations` into the hash chain.

        Returns the number of newly sealed operations.
        """
        rows = self._conn.execute(
            """
            SELECT o.op_id, o.device_id, o.vector_clock, o.hlc, o.table_name,
                   o.op_type, o.row_pk, o.old_values, o.new_values,
                   o.schema_version, o.created_at
            FROM sync_operations o
            LEFT JOIN sync_audit_chain c ON o.op_id = c.op_id
            WHERE c.op_id IS NULL
            ORDER BY o.created_at ASC, o.op_id ASC
            """
        ).fetchall()

        if not rows:
            return 0

        next_seq, prev_hash = self._get_head()
        now = int(time.time() * 1_000_000)

        self._conn.execute("BEGIN")
        try:
            for row in rows:
                (
                    op_id,
                    device_id,
                    vector_clock,
                    hlc,
                    table_name,
                    op_type,
                    row_pk,
                    old_values,
                    new_values,
                    schema_version,
                    created_at,
                ) = row
                next_seq += 1
                payload_hash = compute_payload_hash(
                    op_id,
                    device_id,
                    vector_clock,
                    hlc,
                    table_name,
                    op_type,
                    row_pk,
                    old_values,
                    new_values,
                    schema_version,
                    created_at,
                )
                entry_hash = compute_entry_hash(
                    next_seq,
                    prev_hash,
                    payload_hash,
                    _to_bytes(op_id).hex(),
                    table_name,
                    op_type,
                    created_at,
                )
                self._conn.execute(
                    """
                    INSERT INTO sync_audit_chain (
                        seq, op_id, device_id, table_name, op_type,
                        created_at, payload_hash, prev_hash, entry_hash, sealed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        next_seq,
                        op_id,
                        device_id,
                        table_name,
                        op_type,
                        created_at,
                        payload_hash,
                        prev_hash,
                        entry_hash,
                        now,
                    ),
                )
                prev_hash = entry_hash
            self._conn.execute("COMMIT")
            return len(rows)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def verify_chain(self) -> AuditVerificationResult:
        """
        Verify every hash link and cross-check each sealed entry against the
        live `sync_operations` row to detect tampering, deletion, or reordering.
        """
        total_ops = int(
            self._conn.execute("SELECT COUNT(*) FROM sync_operations").fetchone()[0]
        )
        chain_rows = self._conn.execute(
            """
            SELECT c.seq, c.op_id, c.device_id, c.table_name, c.op_type,
                   c.created_at, c.payload_hash, c.prev_hash, c.entry_hash,
                   o.op_id, o.vector_clock, o.hlc, o.row_pk,
                   o.old_values, o.new_values, o.schema_version, o.device_id,
                   o.table_name, o.op_type, o.created_at
            FROM sync_audit_chain c
            LEFT JOIN sync_operations o ON c.op_id = o.op_id
            ORDER BY c.seq ASC
            """
        ).fetchall()

        sealed_count = len(chain_rows)
        unsealed_count = max(0, total_ops - sealed_count)
        expected_prev = GENESIS_HASH
        expected_seq = 1

        for row in chain_rows:
            (
                seq,
                c_op_id,
                _c_dev_id,
                c_table,
                c_op_type,
                c_created,
                stored_payload_hash,
                stored_prev_hash,
                stored_entry_hash,
                o_op_id,
                o_vc,
                o_hlc,
                o_row_pk,
                o_old_vals,
                o_new_vals,
                o_schema_ver,
                o_dev_id,
                o_table,
                o_op_type,
                o_created,
            ) = row

            if seq != expected_seq:
                return AuditVerificationResult(
                    valid=False,
                    sealed_count=sealed_count,
                    total_operations=total_ops,
                    unsealed_count=unsealed_count,
                    head_hash=expected_prev,
                    broken_at_seq=seq,
                    reason=f"sequence_gap_expected_{expected_seq}_got_{seq}",
                )

            if stored_prev_hash != expected_prev:
                return AuditVerificationResult(
                    valid=False,
                    sealed_count=sealed_count,
                    total_operations=total_ops,
                    unsealed_count=unsealed_count,
                    head_hash=expected_prev,
                    broken_at_seq=seq,
                    reason="prev_hash_mismatch",
                )

            if o_op_id is None:
                return AuditVerificationResult(
                    valid=False,
                    sealed_count=sealed_count,
                    total_operations=total_ops,
                    unsealed_count=unsealed_count,
                    head_hash=expected_prev,
                    broken_at_seq=seq,
                    reason="referenced_operation_deleted",
                )

            live_payload_hash = compute_payload_hash(
                o_op_id,
                o_dev_id,
                o_vc,
                o_hlc,
                o_table,
                o_op_type,
                o_row_pk,
                o_old_vals,
                o_new_vals,
                o_schema_ver,
                o_created,
            )
            if not hmac.compare_digest(live_payload_hash, stored_payload_hash):
                return AuditVerificationResult(
                    valid=False,
                    sealed_count=sealed_count,
                    total_operations=total_ops,
                    unsealed_count=unsealed_count,
                    head_hash=expected_prev,
                    broken_at_seq=seq,
                    reason="operation_payload_tampered",
                )

            expected_entry_hash = compute_entry_hash(
                seq,
                stored_prev_hash,
                stored_payload_hash,
                _to_bytes(c_op_id).hex(),
                c_table,
                c_op_type,
                c_created,
            )
            if not hmac.compare_digest(expected_entry_hash, stored_entry_hash):
                return AuditVerificationResult(
                    valid=False,
                    sealed_count=sealed_count,
                    total_operations=total_ops,
                    unsealed_count=unsealed_count,
                    head_hash=expected_prev,
                    broken_at_seq=seq,
                    reason="entry_hash_tampered",
                )

            expected_prev = stored_entry_hash
            expected_seq += 1

        return AuditVerificationResult(
            valid=True,
            sealed_count=sealed_count,
            total_operations=total_ops,
            unsealed_count=unsealed_count,
            head_hash=expected_prev,
            broken_at_seq=None,
            reason="ok",
        )

    def anchor_chain(
        self,
        device_id_hex: str,
        anchor_path: str | Path | None = None,
        ed25519_seed: bytes | str | None = None,
        webhook_url: str | None = None,
        post_fn: Callable[[str, dict[str, Any]], None] | None = None,
        seal_first: bool = True,
    ) -> dict[str, Any]:
        """
        Persist an immutable external hash anchor receipt for the current chain head.

        Anchoring outside SQLite (append-only file / WORM storage / S3 / webhook)
        prevents even a rogue DBA with full DB write access from rewriting history.
        """
        if seal_first:
            self.seal_pending_operations()
        head_seq, head_hash = self._get_head()
        receipt = create_anchor_receipt(
            seq=head_seq,
            head_hash=head_hash,
            device_id_hex=device_id_hex,
            ed25519_seed=ed25519_seed,
        )

        targets: list[str] = []
        if anchor_path is not None:
            dest = Path(anchor_path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            line = json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n"
            with open(dest, "a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
            targets.append(f"file:{dest}")

        if webhook_url:
            sender = post_fn or _default_anchor_post
            sender(webhook_url, receipt)
            targets.append(f"webhook:{webhook_url}")

        self._conn.execute(
            """
            INSERT INTO sync_audit_anchors (
                seq, head_hash, device_id, anchored_at, anchor_target,
                signature_alg, public_key, signature
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt["seq"],
                receipt["head_hash"],
                receipt["device_id"],
                receipt["anchored_at"],
                ",".join(targets) if targets else "memory",
                receipt.get("signature_alg"),
                receipt.get("public_key"),
                receipt.get("signature"),
            ),
        )
        self._conn.commit()
        return receipt

    def verify_against_anchor(
        self,
        anchor_receipt_or_path: dict[str, Any] | str | Path,
        expected_public_key: bytes | str | None = None,
    ) -> AnchorVerificationResult:
        """
        Verify both the internal hash chain AND every external anchor checkpoint.

        Catches full-chain rewrites where an attacker deletes and recomputes
        `sync_audit_chain` from scratch over tampered operations.
        """
        chain_res = self.verify_chain()
        if not chain_res.valid:
            return AnchorVerificationResult(
                valid=False,
                chain_result=chain_res,
                anchors_checked=0,
                failed_anchor_seq=chain_res.broken_at_seq,
                reason=f"chain_invalid:{chain_res.reason}",
            )

        receipts = load_anchor_receipts(anchor_receipt_or_path)
        if not receipts:
            return AnchorVerificationResult(
                valid=False,
                chain_result=chain_res,
                anchors_checked=0,
                failed_anchor_seq=None,
                reason="no_anchor_receipts_found",
            )

        checked = 0
        for receipt in receipts:
            seq = int(receipt.get("seq", -1))
            expected_hash = str(receipt.get("head_hash", ""))
            if not verify_anchor_receipt(receipt, public_key=expected_public_key):
                return AnchorVerificationResult(
                    valid=False,
                    chain_result=chain_res,
                    anchors_checked=checked,
                    failed_anchor_seq=seq,
                    reason="anchor_signature_invalid",
                )
            if seq == 0:
                if expected_hash != GENESIS_HASH:
                    return AnchorVerificationResult(
                        valid=False,
                        chain_result=chain_res,
                        anchors_checked=checked,
                        failed_anchor_seq=0,
                        reason="anchor_hash_mismatch",
                    )
                checked += 1
                continue

            row = self._conn.execute(
                "SELECT entry_hash FROM sync_audit_chain WHERE seq = ?",
                (seq,),
            ).fetchone()
            if row is None:
                return AnchorVerificationResult(
                    valid=False,
                    chain_result=chain_res,
                    anchors_checked=checked,
                    failed_anchor_seq=seq,
                    reason="anchor_seq_missing",
                )
            if not hmac.compare_digest(str(row[0]), expected_hash):
                return AnchorVerificationResult(
                    valid=False,
                    chain_result=chain_res,
                    anchors_checked=checked,
                    failed_anchor_seq=seq,
                    reason="anchor_hash_mismatch",
                )
            checked += 1

        return AnchorVerificationResult(
            valid=True,
            chain_result=chain_res,
            anchors_checked=checked,
            failed_anchor_seq=None,
            reason="ok",
        )

    def export_compliance_report(
        self,
        device_id_hex: str,
        signing_secret: bytes | str | None = None,
        ed25519_seed: bytes | str | None = None,
        anchor_receipt: dict[str, Any] | None = None,
        seal_first: bool = True,
    ) -> dict[str, Any]:
        """Export an auditable compliance certificate (Ed25519 asymmetric or HMAC-SHA256)."""
        newly_sealed = self.seal_pending_operations() if seal_first else 0
        verification = self.verify_chain()

        breakdown_rows = self._conn.execute(
            """
            SELECT table_name, op_type, COUNT(*)
            FROM sync_audit_chain
            GROUP BY table_name, op_type
            ORDER BY table_name ASC, op_type ASC
            """
        ).fetchall()
        table_breakdown: dict[str, dict[str, int]] = {}
        for tname, otype, cnt in breakdown_rows:
            table_breakdown.setdefault(tname, {})[otype] = int(cnt)

        certificate: dict[str, Any] = {
            "format": "sqlite-sync-compliance-v1",
            "device_id": device_id_hex,
            "generated_at": int(time.time()),
            "newly_sealed": newly_sealed,
            "verification": verification.to_dict(),
            "table_breakdown": table_breakdown,
        }
        if anchor_receipt is not None:
            certificate["anchor"] = anchor_receipt

        if ed25519_seed is not None:
            seed_bytes = _normalize_key_bytes(ed25519_seed, 32, "Ed25519 seed")
            canonical = _canonical_json_bytes(certificate)
            pub_hex = rust_backend.ed25519_public_key(seed_bytes).hex()
            sig_hex = rust_backend.ed25519_sign(seed_bytes, canonical).hex()
            certificate["signature_alg"] = "Ed25519"
            certificate["public_key"] = pub_hex
            certificate["signature"] = sig_hex
        elif signing_secret is not None:
            secret_bytes = (
                signing_secret.encode("utf-8")
                if isinstance(signing_secret, str)
                else signing_secret
            )
            canonical = _canonical_json_bytes(certificate)
            certificate["signature_alg"] = "HMAC-SHA256"
            certificate["signature"] = hmac.new(
                secret_bytes, canonical, hashlib.sha256
            ).hexdigest()

        return certificate


def verify_compliance_report(
    certificate: dict[str, Any],
    signing_secret: bytes | str | None = None,
    public_key: bytes | str | None = None,
) -> bool:
    """
    Verify an exported compliance certificate signature.

    - For `"Ed25519"` certificates: pass the trusted `public_key` (hex or 32 bytes).
      Never requires sharing a signing secret with auditors.
    - For `"HMAC-SHA256"` certificates: pass the shared `signing_secret`.
    """
    provided_sig = certificate.get("signature")
    alg = certificate.get("signature_alg")
    if not provided_sig or not alg:
        return False

    if alg == "Ed25519":
        if public_key is None:
            return False
        try:
            expected_pk_hex = _normalize_key_bytes(public_key, 32, "Ed25519 public key").hex()
        except ValueError:
            return False
        cert_pk = certificate.get("public_key")
        if cert_pk and not hmac.compare_digest(expected_pk_hex, str(cert_pk).lower()):
            return False
        unsigned = {
            k: v
            for k, v in certificate.items()
            if k not in ("signature", "signature_alg", "public_key")
        }
        return rust_backend.ed25519_verify(
            expected_pk_hex, _canonical_json_bytes(unsigned), str(provided_sig)
        )

    if alg == "HMAC-SHA256":
        if signing_secret is None:
            return False
        secret_bytes = (
            signing_secret.encode("utf-8")
            if isinstance(signing_secret, str)
            else signing_secret
        )
        unsigned = {
            k: v for k, v in certificate.items() if k not in ("signature", "signature_alg")
        }
        expected_sig = hmac.new(
            secret_bytes, _canonical_json_bytes(unsigned), hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(str(provided_sig), expected_sig)

    return False
