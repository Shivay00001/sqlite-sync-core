"""
apply.py - Operation application to user tables.

Applies sync operations to user tables.
Operations are applied inside transactions for atomicity.
"""

import re
import sqlite3
import logging

from typing import Any
from sqlite_sync.config import RESERVED_TABLE_NAMES
from sqlite_sync.log.operations import SyncOperation
from sqlite_sync.utils.msgpack_codec import unpack_dict, unpack_primary_key
from sqlite_sync.errors import OperationError, DatabaseError, ValidationError

logger = logging.getLogger("sqlite_sync.apply")

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str, kind: str = "identifier") -> str:
    """Validate a SQL identifier against strict allowlist to prevent SQL injection."""
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValidationError(
            f"Invalid SQL {kind}: {name!r}",
            field=kind,
            value=name,
        )
    return name


def _quote_ident(name: str, kind: str = "identifier") -> str:
    return f'"{_validate_identifier(name, kind)}"'


def _validate_target_table(table_name: str) -> str:
    """Ensure remote operations cannot mutate reserved or internal SQLite tables."""
    _validate_identifier(table_name, "table_name")
    lowered = table_name.lower()
    if (
        lowered in RESERVED_TABLE_NAMES
        or lowered.startswith("sqlite_")
        or lowered.startswith("sync_")
    ):
        raise OperationError(
            f"Remote operation forbidden on reserved table: {table_name}",
            table_name=table_name,
        )
    return table_name


def apply_operation(
    conn: sqlite3.Connection,
    op: SyncOperation,
) -> None:
    """
    Apply a sync operation to the user table.
    """
    _validate_target_table(op.table_name)
    if op.op_type == "INSERT":
        _apply_insert(conn, op)
    elif op.op_type == "UPDATE":
        _apply_update(conn, op)
    elif op.op_type == "DELETE":
        _apply_delete(conn, op)
    else:
        raise OperationError(
            f"Unknown operation type: {op.op_type}",
            op_id=op.op_id,
            op_type=op.op_type,
            table_name=op.table_name,
        )


def _apply_insert(conn: sqlite3.Connection, op: SyncOperation) -> None:
    """Apply INSERT operation."""
    if op.new_values is None:
        raise OperationError(
            "INSERT operation has no new_values",
            op_id=op.op_id,
            op_type="INSERT",
            table_name=op.table_name,
        )
    
    values_dict = unpack_dict(op.new_values)
    
    if not values_dict:
        raise OperationError(
            "INSERT operation has empty new_values",
            op_id=op.op_id,
            op_type="INSERT",
            table_name=op.table_name,
        )
    
    q_table = _quote_ident(op.table_name, "table_name")
    columns = [_quote_ident(col, "column_name") for col in values_dict.keys()]
    placeholders = ", ".join(["?"] * len(columns))
    column_list = ", ".join(columns)
    
    sql = f"INSERT OR IGNORE INTO {q_table} ({column_list}) VALUES ({placeholders})"
    
    try:
        conn.execute(sql, list(values_dict.values()))
    except sqlite3.Error as e:
        raise DatabaseError(
            f"INSERT failed: {e}",
            operation="apply_insert",
            sql=sql,
        ) from e


def _get_pk_columns(
    conn: sqlite3.Connection,
    table_name: str,
    fallback_keys: list[str],
    pk_len: int = 1,
) -> list[str]:
    """Query SQLite schema for primary key columns ordered by PK ordinal."""
    q_table = _quote_ident(table_name, "table_name")
    cursor = conn.execute(f"PRAGMA table_info({q_table})")
    columns_info = cursor.fetchall()
    pk_entries = [(info[5], info[1]) for info in columns_info if info[5] > 0]
    pk_entries.sort(key=lambda item: item[0])
    if pk_entries:
        return [col for _, col in pk_entries]
    logger.warning("No PK found for %s, falling back to first column(s)", table_name)
    return fallback_keys[:pk_len]


def _build_pk_where(
    conn: sqlite3.Connection,
    table_name: str,
    pk_value: Any,
    fallback_keys: list[str],
) -> tuple[str, list[Any]]:
    """Build parameterized WHERE clause targeting the table's real PK columns."""
    if isinstance(pk_value, (list, tuple)):
        pk_columns = _get_pk_columns(conn, table_name, fallback_keys, len(pk_value))
        where_clause = " AND ".join(f"{_quote_ident(col, 'column_name')} = ?" for col in pk_columns)
        where_values = list(pk_value)
    else:
        pk_columns = _get_pk_columns(conn, table_name, fallback_keys, 1)
        where_clause = f"{_quote_ident(pk_columns[0], 'column_name')} = ?"
        where_values = [pk_value]
    return where_clause, where_values


def _apply_update(conn: sqlite3.Connection, op: SyncOperation) -> None:
    """Apply UPDATE operation."""
    if op.new_values is None:
        raise OperationError(
            "UPDATE operation has no new_values",
            op_id=op.op_id,
            op_type="UPDATE",
            table_name=op.table_name,
        )
    
    values_dict = unpack_dict(op.new_values)
    pk_value = unpack_primary_key(op.row_pk)
    
    if not values_dict:
        raise OperationError(
            "UPDATE operation has empty new_values",
            op_id=op.op_id,
            op_type="UPDATE",
            table_name=op.table_name,
        )
    
    q_table = _quote_ident(op.table_name, "table_name")
    set_parts = []
    set_values = []
    
    for col, val in values_dict.items():
        set_parts.append(f"{_quote_ident(col, 'column_name')} = ?")
        set_values.append(val)
    
    set_clause = ", ".join(set_parts)
    where_clause, where_values = _build_pk_where(
        conn, op.table_name, pk_value, list(values_dict.keys())
    )
    
    sql = f"UPDATE {q_table} SET {set_clause} WHERE {where_clause}"
    
    try:
        conn.execute(sql, set_values + where_values)
    except sqlite3.Error as e:
        raise DatabaseError(
            f"UPDATE failed: {e}",
            operation="apply_update",
            sql=sql,
        ) from e


def _apply_delete(conn: sqlite3.Connection, op: SyncOperation) -> None:
    """Apply DELETE operation."""
    if op.old_values is None:
        raise OperationError(
            "DELETE operation has no old_values",
            op_id=op.op_id,
            op_type="DELETE",
            table_name=op.table_name,
        )
    
    old_dict = unpack_dict(op.old_values)
    pk_value = unpack_primary_key(op.row_pk)
    q_table = _quote_ident(op.table_name, "table_name")
    where_clause, where_values = _build_pk_where(
        conn, op.table_name, pk_value, list(old_dict.keys())
    )
    
    sql = f"DELETE FROM {q_table} WHERE {where_clause}"
    
    try:
        conn.execute(sql, where_values)
    except sqlite3.Error as e:
        raise DatabaseError(
            f"DELETE failed: {e}",
            operation="apply_delete",
            sql=sql,
        ) from e

def apply_operation_raw(
    conn: sqlite3.Connection,
    table_name: str,
    row_pk: bytes,
    values_dict: dict[str, Any]
) -> None:
    """
    Apply a dictionary of values directly to a user table.
    Used for merged states in advanced synchronization.
    """
    if not values_dict:
        return

    _validate_target_table(table_name)
    q_table = _quote_ident(table_name, "table_name")
    pk_value = unpack_primary_key(row_pk)
    
    set_parts = []
    set_values = []
    for col, val in values_dict.items():
        set_parts.append(f"{_quote_ident(col, 'column_name')} = ?")
        set_values.append(val)
    set_clause = ", ".join(set_parts)

    where_clause, where_values = _build_pk_where(
        conn, table_name, pk_value, list(values_dict.keys())
    )

    sql = f"UPDATE {q_table} SET {set_clause} WHERE {where_clause}"
    cursor = conn.execute(sql, set_values + where_values)
    
    if cursor.rowcount == 0:
        columns = [_quote_ident(col, "column_name") for col in values_dict.keys()]
        placeholders = ", ".join(["?"] * len(columns))
        sql = f"INSERT OR IGNORE INTO {q_table} ({', '.join(columns)}) VALUES ({placeholders})"
        conn.execute(sql, list(values_dict.values()))
