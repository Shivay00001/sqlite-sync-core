"""
integrity_chain.py - Tamper-evident cryptographic audit ledger for sqlite-sync-core.

USP for regulated & commercial deployments (finance/POS, healthcare, PDI,
field logistics, legal): proves that offline SQLite operations captured across
disconnected devices were NEVER silently modified, reordered, or deleted.

Uses standard FIPS 180-4 SHA-256 hash chaining and optional HMAC-SHA256
certificate signing (zero external dependencies, zero phone-home telemetry).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import time
from dataclasses import dataclass
from typing import Any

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

    def export_compliance_report(
        self,
        device_id_hex: str,
        signing_secret: bytes | str | None = None,
        seal_first: bool = True,
    ) -> dict[str, Any]:
        """Export an auditable, optionally HMAC-SHA256 signed compliance certificate."""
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

        if signing_secret is not None:
            secret_bytes = (
                signing_secret.encode("utf-8")
                if isinstance(signing_secret, str)
                else signing_secret
            )
            canonical = json.dumps(certificate, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
            certificate["signature_alg"] = "HMAC-SHA256"
            certificate["signature"] = hmac.new(
                secret_bytes, canonical, hashlib.sha256
            ).hexdigest()

        return certificate


def verify_compliance_report(
    certificate: dict[str, Any],
    signing_secret: bytes | str,
) -> bool:
    """Verify the HMAC-SHA256 signature on an exported compliance certificate."""
    provided_sig = certificate.get("signature")
    if not provided_sig or certificate.get("signature_alg") != "HMAC-SHA256":
        return False
    secret_bytes = (
        signing_secret.encode("utf-8")
        if isinstance(signing_secret, str)
        else signing_secret
    )
    unsigned = {
        k: v for k, v in certificate.items() if k not in ("signature", "signature_alg")
    }
    canonical = json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
    expected_sig = hmac.new(secret_bytes, canonical, hashlib.sha256).hexdigest()
    return hmac.compare_digest(str(provided_sig), expected_sig)
