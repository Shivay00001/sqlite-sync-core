"""
mcp_server.py - Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio.

Enables AI agents (Claude, Cursor, Codex, Antigravity, custom tool runners)
to inspect status, resolve conflicts, export/import bundles, create snapshots,
apply safe additive schema migrations, and execute strictly read-only SELECT
queries against a sqlite-sync-core database.

Zero external MCP dependencies required — pure Python stdlib JSON-RPC 2.0.
"""

from __future__ import annotations

import json
import re
import sqlite3
import sys
from typing import Any, Callable, TextIO

from sqlite_sync import __version__, rust_backend
from sqlite_sync.db.connection import verify_integrity
from sqlite_sync.engine import SyncEngine
from sqlite_sync.licensing import get_active_license

PROTOCOL_VERSION = "2024-11-05"
_READONLY_MAX_ROWS = 200
_ALLOWED_QUERY_START = re.compile(r"^\s*(SELECT|WITH)\b", re.IGNORECASE)
_FORBIDDEN_SQL_TOKENS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|VACUUM|PRAGMA|REINDEX)\b",
    re.IGNORECASE,
)

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "sync_status",
        "description": "Return device ID, vector clock, schema version, conflict count, Rust backend mode, and active license tier.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "sync_health",
        "description": "Run SQLite integrity check and Rust backend self-test.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "sync_list_conflicts",
        "description": "List all unresolved sync conflicts in the database.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "sync_resolve_conflict",
        "description": "Manually resolve a conflict by choosing 'local' or 'remote'.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "conflict_id": {"type": "string", "description": "32-char hex conflict ID"},
                "resolution": {"type": "string", "enum": ["local", "remote"]},
            },
            "required": ["conflict_id", "resolution"],
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_export_bundle",
        "description": "Export delta operations for a peer device ID into a .bundle SQLite file.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "peer_device_id": {"type": "string", "description": "32-char hex peer device ID"},
                "output_path": {"type": "string", "description": "Filesystem path for output bundle"},
            },
            "required": ["peer_device_id", "output_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_import_bundle",
        "description": "Validate and import a .bundle SQLite file idempotently.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "bundle_path": {"type": "string", "description": "Path to .bundle SQLite file"},
            },
            "required": ["bundle_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_snapshot",
        "description": "Create a point-in-time snapshot of all user tables.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "sync_migrate_add_column",
        "description": "Apply a safe additive column migration that propagates across peers.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table_name": {"type": "string"},
                "column_name": {"type": "string"},
                "column_type": {
                    "type": "string",
                    "enum": ["TEXT", "INTEGER", "REAL", "BLOB", "NUMERIC"],
                    "default": "TEXT",
                },
                "default_value": {"description": "Optional default literal"},
            },
            "required": ["table_name", "column_name"],
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_query_readonly",
        "description": "Execute a strictly read-only SELECT query (capped at 200 rows) to inspect synced data safely.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": {"type": "string", "description": "Single read-only SELECT/WITH statement"},
                "max_rows": {"type": "integer", "minimum": 1, "maximum": 200, "default": 50},
            },
            "required": ["sql"],
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_audit_verify",
        "description": "Seal pending operations and verify the tamper-evident SHA-256 audit hash chain.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "sync_audit_export",
        "description": "Export a structured compliance audit certificate (Ed25519 asymmetric or HMAC-SHA256 signed).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "signing_secret": {"type": "string", "description": "Optional HMAC signing secret"},
                "ed25519_seed": {"type": "string", "description": "Optional 64-char hex Ed25519 seed for public-key-verifiable certificates"},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "sync_audit_verify_anchor",
        "description": "Verify the audit chain against an external anchor receipt file (.jsonl/.json) to detect full-chain rewrites.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "anchor_path": {"type": "string", "description": "Path to external anchor JSON/JSONL receipt file"},
                "public_key": {"type": "string", "description": "Optional 64-char hex Ed25519 public key to validate anchor signatures"},
            },
            "required": ["anchor_path"],
            "additionalProperties": False,
        },
    },
]


def _validate_readonly_sql(sql: str) -> str:
    stripped = sql.strip().rstrip(";").strip()
    if not stripped:
        raise ValueError("SQL query must not be empty")
    if ";" in stripped or "--" in stripped or "/*" in stripped:
        raise ValueError("Only a single SELECT statement without comments is allowed")
    if not _ALLOWED_QUERY_START.match(stripped):
        raise ValueError("Only SELECT or WITH queries are permitted")
    if _FORBIDDEN_SQL_TOKENS.search(stripped):
        raise ValueError("Query contains forbidden write or DDL keyword")
    return stripped


class SyncMCPServer:
    """JSON-RPC 2.0 MCP server bound to a single sqlite-sync-core database."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._handlers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
            "sync_status": self._tool_status,
            "sync_health": self._tool_health,
            "sync_list_conflicts": self._tool_list_conflicts,
            "sync_resolve_conflict": self._tool_resolve_conflict,
            "sync_export_bundle": self._tool_export_bundle,
            "sync_import_bundle": self._tool_import_bundle,
            "sync_snapshot": self._tool_snapshot,
            "sync_migrate_add_column": self._tool_migrate_add_column,
            "sync_query_readonly": self._tool_query_readonly,
            "sync_audit_verify": self._tool_audit_verify,
            "sync_audit_export": self._tool_audit_export,
            "sync_audit_verify_anchor": self._tool_audit_verify_anchor,
        }

    def _open_engine(self) -> SyncEngine:
        eng = SyncEngine(self.db_path)
        eng.initialize()
        return eng

    def _tool_status(self, _args: dict[str, Any]) -> dict[str, Any]:
        with self._open_engine() as eng:
            return {
                "device_id": eng.device_id.hex(),
                "vector_clock": eng.get_vector_clock(),
                "schema_version": eng.get_schema_version(),
                "unresolved_conflicts": len(eng.get_unresolved_conflicts()),
                "rust_backend_mode": rust_backend.get_backend_mode(),
                "version": __version__,
                "license": get_active_license().to_dict(),
            }

    def _tool_health(self, _args: dict[str, Any]) -> dict[str, Any]:
        with self._open_engine() as eng:
            ok = verify_integrity(eng.connection)
        rust_info = rust_backend.rust_self_test()
        return {
            "healthy": ok,
            "sqlite_integrity": "ok" if ok else "failed",
            "rust_backend_mode": rust_backend.get_backend_mode(),
            "rust_self_test": rust_info or {"status": "unavailable"},
        }

    def _tool_list_conflicts(self, _args: dict[str, Any]) -> dict[str, Any]:
        with self._open_engine() as eng:
            conflicts = eng.get_unresolved_conflicts()
            return {
                "count": len(conflicts),
                "conflicts": [
                    {
                        "conflict_id": c.conflict_id.hex(),
                        "table_name": c.table_name,
                        "row_pk": c.row_pk.hex(),
                        "local_op_id": c.local_op_id.hex(),
                        "remote_op_id": c.remote_op_id.hex(),
                        "detected_at": c.detected_at,
                    }
                    for c in conflicts
                ],
            }

    def _tool_resolve_conflict(self, args: dict[str, Any]) -> dict[str, Any]:
        conflict_id = str(args["conflict_id"])
        resolution = str(args["resolution"])
        with self._open_engine() as eng:
            eng.resolve_conflict(conflict_id, resolution)
        return {"status": "resolved", "conflict_id": conflict_id, "resolution": resolution}

    def _tool_export_bundle(self, args: dict[str, Any]) -> dict[str, Any]:
        peer_hex = str(args["peer_device_id"])
        output_path = str(args["output_path"])
        peer_bytes = bytes.fromhex(peer_hex)
        if len(peer_bytes) != 16:
            raise ValueError("peer_device_id must be 16 bytes (32 hex chars)")
        with self._open_engine() as eng:
            path = eng.generate_bundle(peer_bytes, output_path)
        return {"created": path is not None, "bundle_path": path}

    def _tool_import_bundle(self, args: dict[str, Any]) -> dict[str, Any]:
        bundle_path = str(args["bundle_path"])
        with self._open_engine() as eng:
            res = eng.import_bundle(bundle_path)
        return {
            "bundle_id": res.bundle_id.hex(),
            "source_device_id": res.source_device_id.hex(),
            "op_count": res.op_count,
            "applied_count": res.applied_count,
            "conflict_count": res.conflict_count,
            "duplicate_count": res.duplicate_count,
            "is_duplicate_bundle": res.is_duplicate_bundle,
        }

    def _tool_snapshot(self, _args: dict[str, Any]) -> dict[str, Any]:
        with self._open_engine() as eng:
            snap = eng.create_snapshot()
        return {
            "snapshot_id": snap.snapshot_id.hex(),
            "vector_clock": snap.vector_clock,
            "row_count": snap.row_count,
            "size_bytes": snap.size_bytes,
            "created_at": snap.created_at,
        }

    def _tool_migrate_add_column(self, args: dict[str, Any]) -> dict[str, Any]:
        table_name = str(args["table_name"])
        column_name = str(args["column_name"])
        column_type = str(args.get("column_type", "TEXT"))
        default_value = args.get("default_value")
        with self._open_engine() as eng:
            mig = eng.migrate_schema(table_name, column_name, column_type, default_value)
        return {
            "migration_id": mig.migration_id.hex(),
            "table_name": mig.table_name,
            "column_name": mig.column_name,
            "version_from": mig.version_from,
            "version_to": mig.version_to,
        }

    def _tool_query_readonly(self, args: dict[str, Any]) -> dict[str, Any]:
        sql = _validate_readonly_sql(str(args["sql"]))
        limit = max(1, min(int(args.get("max_rows", 50)), _READONLY_MAX_ROWS))
        # Open SQLite strictly in read-only mode (defense in depth)
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        try:
            conn.execute("PRAGMA query_only = ON")
            cur = conn.execute(sql)
            columns = [d[0] for d in cur.description] if cur.description else []
            raw_rows = cur.fetchmany(limit + 1)
            truncated = len(raw_rows) > limit
            rows = [
                [val.hex() if isinstance(val, (bytes, memoryview)) else val for val in row]
                for row in raw_rows[:limit]
            ]
            return {"columns": columns, "rows": rows, "truncated": truncated}
        finally:
            conn.close()

    def _tool_audit_verify(self, _args: dict[str, Any]) -> dict[str, Any]:
        with self._open_engine() as eng:
            newly_sealed = eng.seal_audit_chain()
            result = eng.verify_audit_integrity().to_dict()
            result["newly_sealed"] = newly_sealed
            return result

    def _tool_audit_export(self, args: dict[str, Any]) -> dict[str, Any]:
        secret = args.get("signing_secret")
        ed_seed = args.get("ed25519_seed")
        with self._open_engine() as eng:
            return eng.export_compliance_report(
                signing_secret=secret,
                ed25519_seed=ed_seed,
            )

    def _tool_audit_verify_anchor(self, args: dict[str, Any]) -> dict[str, Any]:
        anchor_path = str(args["anchor_path"])
        public_key = args.get("public_key")
        with self._open_engine() as eng:
            return eng.verify_audit_anchor(
                anchor_path, expected_public_key=public_key
            ).to_dict()

    def handle_request(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Handle a single JSON-RPC 2.0 request. Returns None for notifications."""
        msg_id = message.get("id")
        method = message.get("method")
        params = message.get("params") or {}

        # Notifications have no id
        if msg_id is None:
            return None

        try:
            if method == "initialize":
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": PROTOCOL_VERSION,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "sqlite-sync-core", "version": __version__},
                    },
                }
            if method == "ping":
                return {"jsonrpc": "2.0", "id": msg_id, "result": {}}
            if method == "tools/list":
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {"tools": TOOL_DEFINITIONS},
                }
            if method == "tools/call":
                tool_name = params.get("name")
                arguments = params.get("arguments") or {}
                handler = self._handlers.get(tool_name)
                if handler is None:
                    return {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "error": {"code": -32601, "message": f"Unknown tool: {tool_name}"},
                    }
                try:
                    data = handler(arguments)
                    return {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps(data, indent=2)}],
                            "structuredContent": data,
                            "isError": False,
                        },
                    }
                except Exception as exc:
                    return {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "result": {
                            "content": [{"type": "text", "text": str(exc)}],
                            "isError": True,
                        },
                    }
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            }
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32603, "message": str(exc)},
            }

    def serve_stdio(self, stdin: TextIO = sys.stdin, stdout: TextIO = sys.stdout) -> None:
        """Run the newline-delimited JSON-RPC 2.0 MCP loop over stdio."""
        for line in stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                stdout.write(json.dumps(err) + "\n")
                stdout.flush()
                continue
            response = self.handle_request(msg)
            if response is not None:
                stdout.write(json.dumps(response) + "\n")
                stdout.flush()
