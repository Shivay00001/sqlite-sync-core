import hmac
import os
import logging
import sqlite3
import threading
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import List, Optional, Dict, Any
from fastapi import FastAPI, HTTPException, Depends, Header, Request, status, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel

from sqlite_sync.config import MAX_BUNDLE_OPERATIONS
from sqlite_sync.engine import SyncEngine
from sqlite_sync.ext.server.auth import AuthManager, DeviceRole
from sqlite_sync.log.operations import SyncOperation
from sqlite_sync.metrics import get_registry, sync_operations_total, sync_conflicts_total
from sqlite_sync.security import SecurityManager, SignedBundle

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("sqlite_sync.server")

class HandshakeRequest(BaseModel):
    device_id: str
    vector_clock: Dict[str, int]
    schema_version: int = 0
    protocol_version: int = 1

class PushRequest(BaseModel):
    device_id: str
    operations: List[Dict[str, Any]]
    bundle_id: Optional[str] = None
    signature: Optional[str] = None

class PullRequest(BaseModel):
    device_id: str
    since_vector_clock: Dict[str, int]
    limit: int = 1000

# Global configuration
DB_PATH = os.environ.get("SQLITE_SYNC_DB_PATH", "sync_server.db")
NONCE_DB_PATH = os.environ.get("SQLITE_SYNC_NONCE_DB_PATH", "sync_nonces.db")
SIGNING_SECRET = os.environ.get("SQLITE_SYNC_SIGNING_SECRET", "change-me-in-production")
SERVER_DEVICE_ID = os.environ.get("SQLITE_SYNC_SERVER_ID", "server-001").encode()
SYNC_ENV = os.environ.get("SQLITE_SYNC_ENV", "development").lower()
RATE_LIMIT_RPM = int(os.environ.get("SQLITE_SYNC_RATE_LIMIT_RPM", "600"))
MAX_BODY_BYTES = int(os.environ.get("SQLITE_SYNC_MAX_BODY_BYTES", str(16 * 1024 * 1024)))
MAX_PULL_LIMIT = 10_000
HTTP_413_STATUS = getattr(status, "HTTP_413_CONTENT_TOO_LARGE", 413)
AUTH_DB_PATH = os.environ.get("SQLITE_SYNC_AUTH_DB_PATH", "")
CORS_ORIGINS = [
    o.strip() for o in os.environ.get("SQLITE_SYNC_CORS_ORIGINS", "").split(",") if o.strip()
]

# Optional per-device AuthManager (API keys / JWT / RBAC)
auth_manager: Optional[AuthManager] = None
_auth_conn: Optional[sqlite3.Connection] = None


def init_auth_manager(db_path: str) -> AuthManager:
    global auth_manager, _auth_conn
    if _auth_conn is not None:
        _auth_conn.close()
    _auth_conn = sqlite3.connect(db_path, check_same_thread=False)
    auth_manager = AuthManager(_auth_conn, jwt_secret=SIGNING_SECRET.encode(), require_approval=False)
    return auth_manager


class SlidingWindowRateLimiter:
    """Thread-safe per-key sliding-window rate limiter with idle bucket pruning."""

    def __init__(self, requests_per_minute: int = 600, max_buckets: int = 10_000):
        self.rpm = max(1, requests_per_minute)
        self.max_buckets = max(1, max_buckets)
        self._hits: Dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()
        self._ops_since_prune = 0

    def _prune_locked(self, cutoff: float) -> None:
        stale_keys = [k for k, dq in self._hits.items() if not dq or dq[-1] <= cutoff]
        for k in stale_keys:
            del self._hits[k]
        # Hard cap safeguard against cardinality exhaustion
        if len(self._hits) > self.max_buckets:
            overflow = len(self._hits) - self.max_buckets
            for k in list(self._hits.keys())[:overflow]:
                del self._hits[k]

    def allow(self, key: str) -> tuple[bool, int]:
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            self._ops_since_prune += 1
            if self._ops_since_prune >= 200 or (
                key not in self._hits and len(self._hits) >= self.max_buckets
            ):
                self._prune_locked(cutoff)
                self._ops_since_prune = 0
                if key not in self._hits and len(self._hits) >= self.max_buckets:
                    overflow = len(self._hits) - self.max_buckets + 1
                    for k in list(self._hits.keys())[:overflow]:
                        del self._hits[k]

            bucket = self._hits[key]
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self.rpm:
                retry_after = max(1, int(60.0 - (now - bucket[0])))
                return False, retry_after
            bucket.append(now)
            return True, 0

    def bucket_count(self) -> int:
        with self._lock:
            return len(self._hits)


rate_limiter = SlidingWindowRateLimiter(RATE_LIMIT_RPM)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if SYNC_ENV == "production" and SIGNING_SECRET == "change-me-in-production":
        raise RuntimeError(
            "Refusing to start in production with default SQLITE_SYNC_SIGNING_SECRET"
        )
    if AUTH_DB_PATH and auth_manager is None:
        init_auth_manager(AUTH_DB_PATH)
    logger.info(f"Starting Sync Server (env={SYNC_ENV}) with DB: {DB_PATH}")
    try:
        with SyncEngine(DB_PATH) as engine:
            engine.initialize()
    except Exception as e:
        logger.error(f"Startup initialization failed: {e}")
    try:
        yield
    finally:
        security_manager.close()
        if _auth_conn is not None:
            _auth_conn.close()


app = FastAPI(title="SQLite Sync Server", lifespan=lifespan)

if CORS_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )


@app.middleware("http")
async def limit_request_body_size(request: Request, call_next):
    content_length = request.headers.get("content-length")
    if content_length:
        try:
            if int(content_length) > MAX_BODY_BYTES:
                return JSONResponse(
                    status_code=HTTP_413_STATUS,
                    content={"detail": f"Request body exceeds limit of {MAX_BODY_BYTES} bytes"},
                )
        except ValueError:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"detail": "Invalid Content-Length header"},
            )
    return await call_next(request)

# Initialize Security Manager
security_manager = SecurityManager(
    device_id=SERVER_DEVICE_ID,
    signing_key=SIGNING_SECRET.encode(),
    nonce_db_path=NONCE_DB_PATH
)

def get_engine() -> SyncEngine:
    if not DB_PATH:
        raise HTTPException(status_code=500, detail="Database path not configured")
    try:
        engine = SyncEngine(DB_PATH)
        return engine
    except Exception as e:
        logger.error(f"Failed to initialize engine: {e}")
        raise HTTPException(status_code=500, detail="Internal Sync Error")

async def verify_request(
    request: Request,
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    x_sync_device_id: Optional[str] = Header(None, alias="X-Sync-Device-Id"),
    x_sync_timestamp: Optional[str] = Header(None, alias="X-Sync-Timestamp"),
    x_sync_nonce: Optional[str] = Header(None, alias="X-Sync-Nonce"),
    x_sync_signature: Optional[str] = Header(None, alias="X-Sync-Signature"),
) -> dict[str, Any]:
    """
    Verify request using EITHER:
    1. Per-device API key (`X-API-Key`) via AuthManager with RBAC role binding, OR
    2. Shared-secret HMAC request signing (`X-Sync-*` headers) with replay protection.
    """
    try:
        # Path 1: Per-device API key authentication + RBAC
        if x_api_key is not None:
            if auth_manager is None:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="API key authentication is not configured",
                )
            auth_res = auth_manager.authenticate_api_key(x_api_key)
            if not auth_res.authenticated or not auth_res.device_id:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid or revoked API key",
                )
            allowed, retry_after = rate_limiter.allow(auth_res.device_id)
            if not allowed:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="Rate limit exceeded",
                    headers={"Retry-After": str(retry_after)},
                )
            return {
                "auth_type": "api_key",
                "device_id": auth_res.device_id,
                "role": auth_res.role,
            }

        # Path 2: HMAC-SHA256 request signing + persistent nonce replay check
        if not all([x_sync_device_id, x_sync_timestamp, x_sync_nonce, x_sync_signature]):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Authentication headers required",
            )

        # 0. Rate limiting
        allowed, retry_after = rate_limiter.allow(x_sync_device_id)
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )

        # 1. Read raw body (with hard size guard)
        body_bytes = await request.body()
        if len(body_bytes) > MAX_BODY_BYTES:
            raise HTTPException(
                status_code=HTTP_413_STATUS,
                detail=f"Request body exceeds limit of {MAX_BODY_BYTES} bytes",
            )
        
        # 2. Reconstruct SignedBundle
        bundle = SignedBundle(
            bundle_data=body_bytes,
            signature=bytes.fromhex(x_sync_signature),
            device_id=bytes.fromhex(x_sync_device_id),
            timestamp=int(x_sync_timestamp),
            nonce=bytes.fromhex(x_sync_nonce),
            signature_type="hmac"
        )
        
        # 3. Verify
        if not security_manager.verify_signature(bundle):
            logger.warning(f"Invalid signature from {x_sync_device_id}")
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid signature or replay detected"
            )
            
        return {
            "auth_type": "hmac",
            "device_id": x_sync_device_id,
            "role": DeviceRole.READ_WRITE,
        }
        
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid header format"
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Verification error: {e}")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Security verification failed"
        )

# Global Exception Handlers
@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
    )

@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    logger.exception("Unhandled exception")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal Server Error"},
    )

@app.get("/sync/health")
async def health_check():
    return {"status": "ok", "service": "sqlite-sync"}


@app.get("/sync/ready")
async def readiness_check(engine: SyncEngine = Depends(get_engine)):
    """Readiness probe verifying SQLite connectivity, quick_check, and schema."""
    try:
        with engine:
            conn = engine.connection
            check = conn.execute("PRAGMA quick_check").fetchone()
            if not check or check[0] != "ok":
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    content={"status": "not_ready", "reason": "integrity_check_failed"},
                )
            _ = engine.get_schema_version()
            return {"status": "ready", "service": "sqlite-sync"}
    except Exception as e:
        logger.error(f"Readiness check failed: {e}")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"status": "not_ready", "reason": "database_unavailable"},
        )


@app.get("/sync/metrics")
async def metrics_endpoint():
    """Prometheus text exposition endpoint."""
    body = get_registry().export_prometheus().strip()
    if not body:
        body = "# HELP sqlite_sync_up 1 if the sync server is running.\n# TYPE sqlite_sync_up gauge\nsqlite_sync_up 1"
    elif "sqlite_sync_up" not in body:
        body = f"# HELP sqlite_sync_up 1 if the sync server is running.\n# TYPE sqlite_sync_up gauge\nsqlite_sync_up 1\n{body}"
    return PlainTextResponse(
        content=body + "\n",
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


def _build_agent_card(service: str) -> dict[str, Any]:
    from sqlite_sync import __version__, rust_backend
    from sqlite_sync.licensing import get_active_license

    return {
        "name": "sqlite-sync-core",
        "service": service,
        "version": __version__,
        "description": "Local-first, offline-first SQLite synchronization core with Rust C-ABI, FastAPI/WS server, and MCP agent interface.",
        "capabilities": [
            "atomic_trigger_capture",
            "tamper_evident_audit_chain",
            "ed25519_audit_signatures",
            "external_hash_anchoring",
            "signed_compliance_reports",
            "delta_bundles",
            "conflict_resolution_lww_manual",
            "http_sync",
            "websocket_sync",
            "api_key_rbac",
            "hmac_signing",
            "schema_evolution",
            "mcp_server",
            "rust_cdylib",
        ],
        "auth_modes": ["hmac_sha256", "api_key_rbac"],
        "signature_algorithms": ["Ed25519", "HMAC-SHA256"],
        "ed25519_provider": rust_backend.get_ed25519_provider(),
        "rust_backend_mode": rust_backend.get_backend_mode(),
        "mcp_command": "sqlite-sync mcp <db_path>",
        "endpoints": {
            "health": "/sync/health",
            "ready": "/sync/ready",
            "metrics": "/sync/metrics",
            "agent_card": "/sync/agent-card",
            "license": "/sync/license",
            "conflicts": "/sync/conflicts",
            "audit_pubkey": "/sync/audit/pubkey",
            "audit_verify": "/sync/audit/verify",
            "audit_export": "/sync/audit/export",
            "handshake": "/sync/handshake",
            "push": "/sync/push",
            "pull": "/sync/pull",
            "websocket": "/ws/sync",
            "openapi": "/openapi.json",
        },
        "license": get_active_license().to_dict(),
    }


@app.get("/sync/agent-card")
async def agent_card():
    """AI agent discovery card describing capabilities, endpoints, and license."""
    return _build_agent_card("sqlite-sync")


@app.get("/sync/license")
async def license_status():
    """Return active license tier and entitlements (zero-telemetry offline check)."""
    from sqlite_sync.licensing import get_active_license

    return get_active_license().to_dict()


def _resolve_audit_pubkey_hex() -> Optional[str]:
    from sqlite_sync import rust_backend

    explicit_pub = os.environ.get("SQLITE_SYNC_AUDIT_ED25519_PUBKEY")
    if explicit_pub:
        return explicit_pub.strip().lower()
    ed_seed = os.environ.get("SQLITE_SYNC_AUDIT_ED25519_SEED")
    if ed_seed:
        return rust_backend.ed25519_public_key(ed_seed.strip()).hex()
    return None


def _run_audit_verify(engine: SyncEngine) -> dict[str, Any]:
    newly_sealed = engine.seal_audit_chain()
    anchor_file = os.environ.get("SQLITE_SYNC_AUDIT_ANCHOR_FILE")
    if anchor_file and os.path.isfile(anchor_file):
        pub_hex = _resolve_audit_pubkey_hex()
        anchor_res = engine.verify_audit_anchor(
            anchor_file, expected_public_key=pub_hex
        ).to_dict()
        res = dict(anchor_res["chain"])
        res["valid"] = bool(anchor_res["valid"])
        if not anchor_res["valid"]:
            res["reason"] = anchor_res["reason"]
        res["anchor_verification"] = {
            "valid": anchor_res["valid"],
            "anchors_checked": anchor_res["anchors_checked"],
            "failed_anchor_seq": anchor_res["failed_anchor_seq"],
            "reason": anchor_res["reason"],
        }
        res["newly_sealed"] = newly_sealed
        return res
    res = engine.verify_audit_integrity().to_dict()
    res["newly_sealed"] = newly_sealed
    return res


def _run_audit_export(engine: SyncEngine, fallback_secret: str) -> dict[str, Any]:
    ed_seed = os.environ.get("SQLITE_SYNC_AUDIT_ED25519_SEED")
    anchor_file = os.environ.get("SQLITE_SYNC_AUDIT_ANCHOR_FILE")
    anchor_webhook = os.environ.get("SQLITE_SYNC_AUDIT_ANCHOR_WEBHOOK")
    anchor = (
        engine.anchor_audit_chain(
            anchor_path=anchor_file or None,
            ed25519_seed=ed_seed or None,
            webhook_url=anchor_webhook or None,
        )
        if (anchor_file or anchor_webhook)
        else None
    )
    return engine.export_compliance_report(
        signing_secret=None if ed_seed else fallback_secret,
        ed25519_seed=ed_seed or None,
        anchor_receipt=anchor,
    )


def _audit_auto_seal_enabled() -> bool:
    raw = os.environ.get("SQLITE_SYNC_AUDIT_AUTO_SEAL", "").lower()
    if raw in ("1", "true", "yes"):
        return True
    if raw in ("0", "false", "no"):
        return False
    return os.environ.get("SQLITE_SYNC_ENV", "development").lower() == "production"


@app.get("/sync/audit/pubkey")
async def audit_pubkey():
    """Return the node's Ed25519 audit public key (if configured) for independent verification."""
    from sqlite_sync import rust_backend

    pub_hex = _resolve_audit_pubkey_hex()
    return {
        "signature_alg": "Ed25519" if pub_hex else "HMAC-SHA256",
        "public_key": pub_hex,
        "ed25519_provider": rust_backend.get_ed25519_provider(),
    }


@app.get("/sync/audit/verify")
async def audit_verify(
    _auth: dict[str, Any] = Depends(verify_request),
    engine: SyncEngine = Depends(get_engine),
):
    """Seal pending ops and verify the tamper-evident audit chain (+ external anchor if configured)."""
    with engine:
        return _run_audit_verify(engine)


@app.get("/sync/audit/export")
async def audit_export(
    _auth: dict[str, Any] = Depends(verify_request),
    engine: SyncEngine = Depends(get_engine),
):
    """Export an Ed25519 (when SQLITE_SYNC_AUDIT_ED25519_SEED is set) or HMAC-SHA256 compliance certificate."""
    with engine:
        return _run_audit_export(engine, SIGNING_SECRET)

@app.post("/sync/handshake", dependencies=[Depends(verify_request)])
async def handshake(request: HandshakeRequest, engine: SyncEngine = Depends(get_engine)):
    """Exchange vector clocks and device info."""
    try:
        with engine:
            local_vc = engine.get_vector_clock()
            server_device_id = engine.device_id.hex()
            schema_info = engine.get_schema_info()
            local_schema_version = schema_info["version"]
            schema_hash = schema_info["hash"]
            
            # Get pending migrations if client is behind
            pending_migrations = []
            migrations_safe = True
            
            if request.schema_version < local_schema_version:
                pending_migrations = engine.get_pending_migrations_for(request.schema_version)
                migrations_safe = engine.are_migrations_safe(pending_migrations)
                
                if not migrations_safe:
                    logger.warning(f"Unsafe migrations detected for client version {request.schema_version}")
                    raise HTTPException(
                        status_code=409, 
                        detail=f"Schema migration required but contains unsafe operations. "
                               f"Server at version {local_schema_version}, Client at {request.schema_version}"
                    )
            
            # Check forward compatibility (client ahead of server)
            if request.schema_version > local_schema_version:
                if not engine.check_compatibility(request.schema_version):
                    logger.warning(f"Schema mismatch: Local {local_schema_version} vs Remote {request.schema_version}")
                    raise HTTPException(
                        status_code=409, 
                        detail=f"Schema incompatibility: Server is at version {local_schema_version}, Client at {request.schema_version}"
                    )
            
            return {
                "device_id": server_device_id,
                "vector_clock": local_vc,
                "schema_version": local_schema_version,
                "schema_hash": schema_hash,
                "pending_migrations": pending_migrations,
                "migrations_safe": migrations_safe,
                "protocol_version": 1
            }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Handshake failed: {e}")
        raise HTTPException(status_code=500, detail="Internal Sync Error")


@app.get("/sync/conflicts")
async def list_conflicts(
    _auth: dict[str, Any] = Depends(verify_request),
    engine: SyncEngine = Depends(get_engine),
):
    """List unresolved conflicts for operator or client inspection."""
    try:
        with engine:
            conflicts = engine.get_unresolved_conflicts()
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
    except Exception as e:
        logger.exception(f"Conflicts query failed: {e}")
        raise HTTPException(status_code=500, detail="Internal Sync Error")


@app.post("/sync/push")
async def push_operations(
    request: PushRequest,
    auth: dict[str, Any] = Depends(verify_request),
    engine: SyncEngine = Depends(get_engine),
):
    """Receive operations from a client."""
    try:
        role = auth.get("role")
        if role not in (DeviceRole.READ_WRITE, DeviceRole.ADMIN):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Write permission required for push",
            )
        if not hmac.compare_digest(request.device_id.lower(), auth["device_id"].lower()):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Device ID mismatch",
            )
        if len(request.operations) > MAX_BUNDLE_OPERATIONS:
            raise HTTPException(
                status_code=HTTP_413_STATUS,
                detail=f"Batch exceeds max limit of {MAX_BUNDLE_OPERATIONS} operations",
            )

        source_device_id = bytes.fromhex(request.device_id)
        if len(source_device_id) != 16:
            raise HTTPException(status_code=400, detail="device_id must be 16 bytes (32 hex chars)")
        
        # Deserialize operations
        ops = []
        for op_dict in request.operations:
            op = SyncOperation(
                op_id=bytes.fromhex(op_dict["op_id"]),
                device_id=bytes.fromhex(op_dict["device_id"]),
                parent_op_id=bytes.fromhex(op_dict["parent_op_id"]) if op_dict.get("parent_op_id") else None,
                vector_clock=op_dict["vector_clock"],
                table_name=op_dict["table_name"],
                op_type=op_dict["op_type"],
                row_pk=bytes.fromhex(op_dict["row_pk"]),
                old_values=bytes.fromhex(op_dict["old_values"]) if op_dict.get("old_values") else None,
                new_values=bytes.fromhex(op_dict["new_values"]) if op_dict.get("new_values") else None,
                schema_version=op_dict["schema_version"],
                created_at=op_dict["created_at"],
                hlc=op_dict.get("hlc") or "0:0:",
                is_local=False,
                applied_at=None
            )
            ops.append(op)

        with engine:
            result = engine.apply_batch(
                operations=ops,
                source_device_id=source_device_id,
                bundle_id=bytes.fromhex(request.bundle_id) if request.bundle_id else None
            )
            if _audit_auto_seal_enabled() and result.applied_count > 0:
                engine.seal_audit_chain()
            sync_operations_total.inc(result.applied_count, op_type="push", status="applied")
            if result.conflict_count:
                sync_conflicts_total.inc(result.conflict_count, table="batch")
            
            return {
                "accepted_count": result.applied_count,
                "conflict_count": result.conflict_count,
                "duplicate_count": result.duplicate_count
            }
            
    except HTTPException:
        raise
    except (ValueError, KeyError) as e:
        raise HTTPException(status_code=400, detail=f"Invalid operation payload: {e}")
    except Exception as e:
        logger.exception(f"Push failed: {e}")
        raise HTTPException(status_code=500, detail="Internal Sync Error")

@app.post("/sync/pull")
async def pull_operations(
    request: PullRequest,
    auth: dict[str, Any] = Depends(verify_request),
    engine: SyncEngine = Depends(get_engine),
):
    """Send operations to a client."""
    try:
        if not hmac.compare_digest(request.device_id.lower(), auth["device_id"].lower()):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Device ID mismatch",
            )
        effective_limit = max(1, min(request.limit, MAX_PULL_LIMIT))
        with engine:
            # Get operations since the client's vector clock
            ops = engine.get_new_operations(since_vector_clock=request.since_vector_clock)
            has_more = len(ops) > effective_limit
            ops = ops[:effective_limit]
            
            # Serialize
            serialized_ops = [serialize_operation(op) for op in ops]
            sync_operations_total.inc(len(serialized_ops), op_type="pull", status="sent")
                
            return {
                "operations": serialized_ops,
                "count": len(serialized_ops),
                "has_more": has_more,
                "server_vector_clock": engine.get_vector_clock()
            }
            
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Pull failed: {e}")
        raise HTTPException(status_code=500, detail="Internal Sync Error")


# =============================================================================
# WebSocket Sync Endpoint
# =============================================================================

class ConnectionManager:
    """Manages active WebSocket connections."""
    
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}
    
    async def connect(self, device_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[device_id] = websocket
        logger.info(f"WebSocket connected: {device_id}")
    
    def disconnect(self, device_id: str):
        if device_id in self.active_connections:
            del self.active_connections[device_id]
            logger.info(f"WebSocket disconnected: {device_id}")
    
    async def send_json(self, device_id: str, data: dict):
        if device_id in self.active_connections:
            await self.active_connections[device_id].send_json(data)


ws_manager = ConnectionManager()


def serialize_operation(op: SyncOperation) -> dict:
    """Serialize operation for WebSocket transport."""
    return {
        "op_id": op.op_id.hex(),
        "device_id": op.device_id.hex(),
        "parent_op_id": op.parent_op_id.hex() if op.parent_op_id else None,
        "vector_clock": op.vector_clock,
        "table_name": op.table_name,
        "op_type": op.op_type,
        "row_pk": op.row_pk.hex(),
        "old_values": op.old_values.hex() if op.old_values else None,
        "new_values": op.new_values.hex() if op.new_values else None,
        "schema_version": op.schema_version,
        "created_at": op.created_at,
        "hlc": op.hlc if isinstance(op.hlc, str) else (op.hlc.hex() if op.hlc else None),
    }


def deserialize_operation(data: dict) -> SyncOperation:
    """Deserialize operation from WebSocket message."""
    return SyncOperation(
        op_id=bytes.fromhex(data["op_id"]),
        device_id=bytes.fromhex(data["device_id"]),
        parent_op_id=bytes.fromhex(data["parent_op_id"]) if data.get("parent_op_id") else None,
        vector_clock=data["vector_clock"],
        table_name=data["table_name"],
        op_type=data["op_type"],
        row_pk=bytes.fromhex(data["row_pk"]),
        old_values=bytes.fromhex(data["old_values"]) if data.get("old_values") else None,
        new_values=bytes.fromhex(data["new_values"]) if data.get("new_values") else None,
        schema_version=data["schema_version"],
        created_at=data["created_at"],
        hlc=data.get("hlc") or "0:0:",
        is_local=False,
        applied_at=None
    )


@app.websocket("/ws/sync")
async def websocket_sync(websocket: WebSocket):
    """
    WebSocket endpoint for real-time sync.
    
    Message types:
    - handshake: Exchange device info and vector clocks
    - push: Send operations from client to server
    - pull: Request operations from server
    - conflict: Report conflict resolution
    - ack: Acknowledge receipt
    - error: Error response
    """
    device_id = None
    authenticated = False
    ws_role = DeviceRole.READ_WRITE
    engine = None
    
    try:
        # Initial connection - wait for authenticated handshake
        await websocket.accept()
        
        while True:
            try:
                message = await websocket.receive_json()
            except Exception:
                break
            
            msg_type = message.get("type")
            
            # Handle handshake
            if msg_type == "handshake":
                device_id = message.get("device_id", "unknown")
                auth_token = message.get("auth_token") or ""
                
                # Authenticate via shared secret OR per-device API key
                auth_ok = hmac.compare_digest(auth_token.encode(), SIGNING_SECRET.encode())
                if auth_ok:
                    ws_role = DeviceRole.READ_WRITE
                elif auth_manager is not None and auth_token.startswith("ssk_"):
                    api_res = auth_manager.authenticate_api_key(auth_token)
                    if api_res.authenticated and api_res.device_id and hmac.compare_digest(
                        device_id.lower(), api_res.device_id.lower()
                    ):
                        auth_ok = True
                        ws_role = api_res.role or DeviceRole.READ_ONLY

                if not auth_ok:
                    await websocket.send_json({
                        "type": "error",
                        "message": "Authentication failed"
                    })
                    await websocket.close(code=1008)
                    break

                authenticated = True
                ws_manager.active_connections[device_id] = websocket
                
                # Get engine and prepare response
                engine = get_engine()
                with engine:
                    schema_info = engine.get_schema_info()
                    client_schema_version = message.get("schema_version", 0)
                    
                    # Get pending migrations if needed
                    pending_migrations = []
                    if client_schema_version < schema_info["version"]:
                        pending_migrations = engine.get_pending_migrations_for(client_schema_version)
                        if not engine.are_migrations_safe(pending_migrations):
                            await websocket.send_json({
                                "type": "error",
                                "message": "Unsafe schema migration required"
                            })
                            break
                    
                    await websocket.send_json({
                        "type": "handshake_response",
                        "device_id": engine.device_id.hex(),
                        "vector_clock": engine.get_vector_clock(),
                        "schema_version": schema_info["version"],
                        "schema_hash": schema_info["hash"],
                        "pending_migrations": pending_migrations
                    })
                
                logger.info(f"WebSocket handshake completed: {device_id}")

            elif not authenticated:
                await websocket.send_json({
                    "type": "error",
                    "message": "Handshake authentication required"
                })
                await websocket.close(code=1008)
                break
            
            # Handle push (receive operations from client)
            elif msg_type == "push":
                if ws_role not in (DeviceRole.READ_WRITE, DeviceRole.ADMIN):
                    await websocket.send_json({
                        "type": "error",
                        "message": "Write permission required for push"
                    })
                    continue

                raw_dev_id = message.get("device_id") or device_id or ""
                if not device_id or not hmac.compare_digest(raw_dev_id.lower(), device_id.lower()):
                    await websocket.send_json({
                        "type": "error",
                        "message": "Device ID mismatch"
                    })
                    continue

                if not engine:
                    engine = get_engine()
                
                operations_data = message.get("operations", [])
                if len(operations_data) > MAX_BUNDLE_OPERATIONS:
                    await websocket.send_json({
                        "type": "error",
                        "message": f"Batch exceeds max limit of {MAX_BUNDLE_OPERATIONS} operations"
                    })
                    continue
                try:
                    ops = [deserialize_operation(op) for op in operations_data]
                except (ValueError, KeyError, TypeError) as exc:
                    await websocket.send_json({
                        "type": "error",
                        "message": f"Invalid operation payload: {exc}"
                    })
                    continue
                
                with engine:
                    try:
                        source_device_id = bytes.fromhex(raw_dev_id)
                        if len(source_device_id) != 16:
                            raise ValueError("device_id must be 16 bytes")
                    except (ValueError, TypeError):
                        source_device_id = b"\x00" * 16
                    result = engine.apply_batch(ops, source_device_id)
                    if _audit_auto_seal_enabled() and result.applied_count > 0:
                        engine.seal_audit_chain()
                    sync_operations_total.inc(result.applied_count, op_type="ws_push", status="applied")
                    if result.conflict_count:
                        sync_conflicts_total.inc(result.conflict_count, table="ws_batch")
                    
                    await websocket.send_json({
                        "type": "push_response",
                        "accepted_count": result.applied_count,
                        "conflict_count": result.conflict_count,
                        "duplicate_count": result.duplicate_count
                    })
            
            # Handle pull (send operations to client)
            elif msg_type == "pull":
                if not engine:
                    engine = get_engine()
                
                since_vc = message.get("since_vector_clock", {})
                limit = max(1, min(int(message.get("limit", 1000)), MAX_PULL_LIMIT))
                
                with engine:
                    ops = engine.get_new_operations(since_vector_clock=since_vc)
                    has_more = len(ops) > limit
                    serialized_ops = [serialize_operation(op) for op in ops[:limit]]
                    sync_operations_total.inc(len(serialized_ops), op_type="ws_pull", status="sent")
                    
                    await websocket.send_json({
                        "type": "pull_response",
                        "operations": serialized_ops,
                        "count": len(serialized_ops),
                        "has_more": has_more,
                        "server_vector_clock": engine.get_vector_clock()
                    })
            
            # Handle conflict resolution
            elif msg_type == "conflict":
                if ws_role not in (DeviceRole.READ_WRITE, DeviceRole.ADMIN):
                    await websocket.send_json({
                        "type": "error",
                        "message": "Write permission required for conflict resolution"
                    })
                    continue
                conflict_id = message.get("conflict_id") or ""
                resolution = message.get("resolution")  # "local" or "remote"
                if (
                    not isinstance(conflict_id, str)
                    or len(conflict_id) != 32
                    or resolution not in ("local", "remote")
                ):
                    await websocket.send_json({
                        "type": "error",
                        "message": "Invalid conflict_id or resolution"
                    })
                    continue
                if not engine:
                    engine = get_engine()
                
                try:
                    with engine:
                        engine.resolve_conflict(conflict_id, resolution)
                        await websocket.send_json({
                            "type": "conflict_response",
                            "status": "resolved",
                            "conflict_id": conflict_id
                        })
                except ValueError as e:
                    await websocket.send_json({
                        "type": "error",
                        "message": f"Conflict resolution failed: {e}"
                    })
                except Exception as e:
                    logger.exception(f"WS conflict resolution error: {e}")
                    await websocket.send_json({
                        "type": "error",
                        "message": "Internal Sync Error"
                    })
            
            # Handle acknowledgment
            elif msg_type == "ack":
                pass  # Client acknowledged, nothing to do
            
            else:
                await websocket.send_json({
                    "type": "error",
                    "message": f"Unknown message type: {msg_type}"
                })
    
    except WebSocketDisconnect:
        logger.info(f"WebSocket client disconnected: {device_id}")
    except Exception as e:
        logger.exception(f"WebSocket error: {e}")
    finally:
        if device_id:
            ws_manager.disconnect(device_id)
        if engine:
            engine.close()


# =============================================================================
# Isolated App Factory (used by SyncNode for unified FastAPI stack)
# =============================================================================

def create_node_app(
    db_path: str,
    signing_secret: str = "change-me-in-production",
    server_device_id: bytes | None = None,
    nonce_db_path: str | None = None,
    auth_db_path: str | None = None,
    rate_limit_rpm: int = 600,
    max_body_bytes: int = 16 * 1024 * 1024,
    cors_origins: Optional[list[str]] = None,
    conflict_resolver: Any = None,
    require_auth: bool = False,
) -> FastAPI:
    """
    Create a self-contained, isolated FastAPI sync server application.

    Unlike the module-level `app`, each instance owns its own database path,
    nonce store, signing secret, rate limiter, and optional AuthManager — so
    multiple `SyncNode` instances can run safely in the same process.
    """
    if (
        os.environ.get("SQLITE_SYNC_ENV", "development").lower() == "production"
        and signing_secret == "change-me-in-production"
    ):
        raise RuntimeError(
            "Refusing to start SyncNode in production mode with the default signing secret."
        )
    resolved_nonce_db = nonce_db_path or f"{db_path}.nonces.db"
    resolved_dev_id = server_device_id or b"node-server-0001"
    node_security = SecurityManager(
        device_id=resolved_dev_id,
        signing_key=signing_secret.encode(),
        nonce_db_path=resolved_nonce_db,
    )
    node_rate_limiter = SlidingWindowRateLimiter(rate_limit_rpm)
    node_ws_manager = ConnectionManager()
    node_auth_conn: Optional[sqlite3.Connection] = None
    node_auth_manager: Optional[AuthManager] = None
    if auth_db_path:
        node_auth_conn = sqlite3.connect(auth_db_path, check_same_thread=False)
        node_auth_manager = AuthManager(
            node_auth_conn, jwt_secret=signing_secret.encode(), require_approval=False
        )

    @asynccontextmanager
    async def node_lifespan(_app: FastAPI):
        try:
            with SyncEngine(db_path, conflict_resolver=conflict_resolver) as eng:
                eng.initialize()
            yield
        finally:
            node_security.close()
            if node_auth_conn is not None:
                node_auth_conn.close()

    node_app = FastAPI(title="SQLite Sync Node", lifespan=node_lifespan)
    node_app.state.security_manager = node_security
    node_app.state.rate_limiter = node_rate_limiter
    node_app.state.auth_manager = node_auth_manager

    if cors_origins:
        node_app.add_middleware(
            CORSMiddleware,
            allow_origins=cors_origins,
            allow_credentials=True,
            allow_methods=["GET", "POST"],
            allow_headers=["*"],
        )

    @node_app.middleware("http")
    async def _node_body_limit(request: Request, call_next):
        cl = request.headers.get("content-length")
        if cl:
            try:
                if int(cl) > max_body_bytes:
                    return JSONResponse(
                        status_code=HTTP_413_STATUS,
                        content={"detail": f"Request body exceeds limit of {max_body_bytes} bytes"},
                    )
            except ValueError:
                return JSONResponse(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    content={"detail": "Invalid Content-Length header"},
                )
        return await call_next(request)

    def _node_engine() -> SyncEngine:
        return SyncEngine(db_path, conflict_resolver=conflict_resolver)

    async def _verify_node_request(
        request: Request,
        x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
        x_sync_device_id: Optional[str] = Header(None, alias="X-Sync-Device-Id"),
        x_sync_timestamp: Optional[str] = Header(None, alias="X-Sync-Timestamp"),
        x_sync_nonce: Optional[str] = Header(None, alias="X-Sync-Nonce"),
        x_sync_signature: Optional[str] = Header(None, alias="X-Sync-Signature"),
    ) -> dict[str, Any]:
        if x_api_key is not None:
            if node_auth_manager is not None:
                res = node_auth_manager.authenticate_api_key(x_api_key)
                if not res.authenticated or not res.device_id:
                    raise HTTPException(status_code=401, detail="Invalid or revoked API key")
                rate_key = res.device_id
                role = res.role or DeviceRole.READ_ONLY
            elif hmac.compare_digest(x_api_key.encode(), signing_secret.encode()):
                rate_key = x_sync_device_id or "shared-secret"
                role = DeviceRole.READ_WRITE
            else:
                raise HTTPException(status_code=401, detail="Invalid API key")

            allowed, retry_after = node_rate_limiter.allow(rate_key)
            if not allowed:
                raise HTTPException(
                    status_code=429,
                    detail="Rate limit exceeded",
                    headers={"Retry-After": str(retry_after)},
                )
            return {"auth_type": "api_key", "device_id": rate_key, "role": role}

        if not require_auth and not any(
            [x_sync_device_id, x_sync_timestamp, x_sync_nonce, x_sync_signature]
        ):
            return {
                "auth_type": "none",
                "device_id": "anonymous",
                "role": DeviceRole.READ_WRITE,
            }

        if not all([x_sync_device_id, x_sync_timestamp, x_sync_nonce, x_sync_signature]):
            raise HTTPException(status_code=401, detail="Authentication headers required")

        allowed, retry_after = node_rate_limiter.allow(x_sync_device_id)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )
        body_bytes = await request.body()
        if len(body_bytes) > max_body_bytes:
            raise HTTPException(status_code=413, detail="Request body too large")
        try:
            bundle = SignedBundle(
                bundle_data=body_bytes,
                signature=bytes.fromhex(x_sync_signature),
                device_id=bytes.fromhex(x_sync_device_id),
                timestamp=int(x_sync_timestamp),
                nonce=bytes.fromhex(x_sync_nonce),
                signature_type="hmac",
            )
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid header format")
        if not node_security.verify_signature(bundle):
            raise HTTPException(status_code=401, detail="Invalid signature or replay detected")
        return {
            "auth_type": "hmac",
            "device_id": x_sync_device_id,
            "role": DeviceRole.READ_WRITE,
        }

    @node_app.get("/sync/health")
    async def _health():
        return {"status": "ok", "service": "sqlite-sync-node"}

    @node_app.get("/sync/ready")
    async def _ready():
        try:
            with _node_engine() as eng:
                check = eng.connection.execute("PRAGMA quick_check").fetchone()
                if not check or check[0] != "ok":
                    return JSONResponse(status_code=503, content={"status": "not_ready"})
                _ = eng.get_schema_version()
                return {"status": "ready", "service": "sqlite-sync-node"}
        except Exception:
            return JSONResponse(status_code=503, content={"status": "not_ready"})

    @node_app.get("/sync/metrics")
    async def _metrics():
        body = get_registry().export_prometheus().strip()
        if not body:
            body = "# HELP sqlite_sync_up 1 if the sync node is running.\n# TYPE sqlite_sync_up gauge\nsqlite_sync_up 1"
        elif "sqlite_sync_up" not in body:
            body = f"# HELP sqlite_sync_up 1 if the sync node is running.\n# TYPE sqlite_sync_up gauge\nsqlite_sync_up 1\n{body}"
        return PlainTextResponse(
            content=body + "\n",
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @node_app.get("/sync/agent-card")
    async def _agent_card():
        return _build_agent_card("sqlite-sync-node")

    @node_app.get("/sync/license")
    async def _license_status():
        from sqlite_sync.licensing import get_active_license

        return get_active_license().to_dict()

    @node_app.get("/sync/audit/pubkey")
    async def _audit_pubkey():
        from sqlite_sync import rust_backend

        pub_hex = _resolve_audit_pubkey_hex()
        return {
            "signature_alg": "Ed25519" if pub_hex else "HMAC-SHA256",
            "public_key": pub_hex,
            "ed25519_provider": rust_backend.get_ed25519_provider(),
        }

    @node_app.get("/sync/audit/verify")
    async def _audit_verify(_auth: dict[str, Any] = Depends(_verify_node_request)):
        with _node_engine() as eng:
            return _run_audit_verify(eng)

    @node_app.get("/sync/audit/export")
    async def _audit_export(_auth: dict[str, Any] = Depends(_verify_node_request)):
        with _node_engine() as eng:
            return _run_audit_export(eng, signing_secret)

    @node_app.get("/sync/conflicts")
    async def _conflicts(_auth: dict[str, Any] = Depends(_verify_node_request)):
        with _node_engine() as eng:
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

    @node_app.post("/sync/handshake")
    async def _handshake(
        req: HandshakeRequest,
        _auth: dict[str, Any] = Depends(_verify_node_request),
    ):
        with _node_engine() as eng:
            info = eng.get_schema_info()
            local_ver = info["version"]
            pending: list[dict] = []
            safe = True
            if req.schema_version < local_ver:
                pending = eng.get_pending_migrations_for(req.schema_version)
                safe = eng.are_migrations_safe(pending)
                if not safe:
                    raise HTTPException(status_code=409, detail="Unsafe schema migration required")
            elif req.schema_version > local_ver and not eng.check_compatibility(req.schema_version):
                raise HTTPException(status_code=409, detail="Schema incompatibility")
            return {
                "device_id": eng.device_id.hex(),
                "vector_clock": eng.get_vector_clock(),
                "schema_version": local_ver,
                "schema_hash": info["hash"],
                "pending_migrations": pending,
                "migrations_safe": safe,
                "protocol_version": 1,
            }

    @node_app.post("/sync/push")
    async def _push(
        req: PushRequest,
        auth: dict[str, Any] = Depends(_verify_node_request),
    ):
        if auth.get("role") not in (DeviceRole.READ_WRITE, DeviceRole.ADMIN):
            raise HTTPException(status_code=403, detail="Write permission required for push")
        if auth["auth_type"] != "none" and not hmac.compare_digest(
            req.device_id.lower(), auth["device_id"].lower()
        ):
            raise HTTPException(status_code=403, detail="Device ID mismatch")
        if len(req.operations) > MAX_BUNDLE_OPERATIONS:
            raise HTTPException(status_code=413, detail="Batch exceeds MAX_BUNDLE_OPERATIONS")
        try:
            source_id = bytes.fromhex(req.device_id)
            if len(source_id) != 16:
                raise ValueError("device_id must be 16 bytes")
            ops = [deserialize_operation(d) for d in req.operations]
        except (ValueError, KeyError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid operation payload: {exc}")
        with _node_engine() as eng:
            result = eng.apply_batch(
                operations=ops,
                source_device_id=source_id,
                bundle_id=bytes.fromhex(req.bundle_id) if req.bundle_id else None,
            )
            if _audit_auto_seal_enabled() and result.applied_count > 0:
                eng.seal_audit_chain()
            sync_operations_total.inc(result.applied_count, op_type="push", status="applied")
            if result.conflict_count:
                sync_conflicts_total.inc(result.conflict_count, table="batch")
            return {
                "accepted_count": result.applied_count,
                "conflict_count": result.conflict_count,
                "duplicate_count": result.duplicate_count,
            }

    @node_app.post("/sync/pull")
    async def _pull(
        req: PullRequest,
        auth: dict[str, Any] = Depends(_verify_node_request),
    ):
        if auth["auth_type"] != "none" and not hmac.compare_digest(
            req.device_id.lower(), auth["device_id"].lower()
        ):
            raise HTTPException(status_code=403, detail="Device ID mismatch")
        eff_limit = max(1, min(req.limit, MAX_PULL_LIMIT))
        with _node_engine() as eng:
            ops = eng.get_new_operations(since_vector_clock=req.since_vector_clock)
            has_more = len(ops) > eff_limit
            serialized = [serialize_operation(op) for op in ops[:eff_limit]]
            sync_operations_total.inc(len(serialized), op_type="pull", status="sent")
            return {
                "operations": serialized,
                "count": len(serialized),
                "has_more": has_more,
                "server_vector_clock": eng.get_vector_clock(),
            }

    @node_app.websocket("/ws/sync")
    async def _ws_sync(websocket: WebSocket):
        device_id = None
        authenticated = False
        ws_role = DeviceRole.READ_WRITE
        eng: Optional[SyncEngine] = None
        try:
            await websocket.accept()
            while True:
                try:
                    msg = await websocket.receive_json()
                except Exception:
                    break
                mtype = msg.get("type")
                if mtype == "handshake":
                    device_id = msg.get("device_id", "unknown")
                    tok = msg.get("auth_token") or ""
                    if not require_auth and not tok:
                        auth_ok = True
                    else:
                        auth_ok = hmac.compare_digest(tok.encode(), signing_secret.encode())
                        if not auth_ok and node_auth_manager is not None and tok.startswith("ssk_"):
                            res = node_auth_manager.authenticate_api_key(tok)
                            if res.authenticated and res.device_id and hmac.compare_digest(
                                device_id.lower(), res.device_id.lower()
                            ):
                                auth_ok = True
                                ws_role = res.role or DeviceRole.READ_ONLY
                    if not auth_ok:
                        await websocket.send_json({"type": "error", "message": "Authentication failed"})
                        await websocket.close(code=1008)
                        break
                    authenticated = True
                    node_ws_manager.active_connections[device_id] = websocket
                    eng = _node_engine()
                    with eng:
                        info = eng.get_schema_info()
                        await websocket.send_json({
                            "type": "handshake_response",
                            "device_id": eng.device_id.hex(),
                            "vector_clock": eng.get_vector_clock(),
                            "schema_version": info["version"],
                            "schema_hash": info["hash"],
                            "pending_migrations": [],
                        })
                elif not authenticated:
                    await websocket.send_json({"type": "error", "message": "Handshake authentication required"})
                    await websocket.close(code=1008)
                    break
                elif mtype == "push":
                    if ws_role not in (DeviceRole.READ_WRITE, DeviceRole.ADMIN):
                        await websocket.send_json({"type": "error", "message": "Write permission required for push"})
                        continue
                    raw_dev = msg.get("device_id") or device_id or ""
                    if not device_id or not hmac.compare_digest(raw_dev.lower(), device_id.lower()):
                        await websocket.send_json({"type": "error", "message": "Device ID mismatch"})
                        continue
                    operations_data = msg.get("operations", [])
                    if len(operations_data) > MAX_BUNDLE_OPERATIONS:
                        await websocket.send_json({
                            "type": "error",
                            "message": f"Batch exceeds max limit of {MAX_BUNDLE_OPERATIONS} operations",
                        })
                        continue
                    try:
                        ops = [deserialize_operation(d) for d in operations_data]
                    except (ValueError, KeyError, TypeError) as exc:
                        await websocket.send_json({
                            "type": "error",
                            "message": f"Invalid operation payload: {exc}",
                        })
                        continue
                    if eng is None:
                        eng = _node_engine()
                    with eng:
                        src_id = bytes.fromhex(raw_dev) if len(raw_dev) == 32 else b"\x00" * 16
                        res = eng.apply_batch(ops, src_id)
                        if _audit_auto_seal_enabled() and res.applied_count > 0:
                            eng.seal_audit_chain()
                        sync_operations_total.inc(res.applied_count, op_type="ws_push", status="applied")
                        if res.conflict_count:
                            sync_conflicts_total.inc(res.conflict_count, table="ws_batch")
                        await websocket.send_json({
                            "type": "push_response",
                            "accepted_count": res.applied_count,
                            "conflict_count": res.conflict_count,
                            "duplicate_count": res.duplicate_count,
                        })
                elif mtype == "pull":
                    if eng is None:
                        eng = _node_engine()
                    limit = max(1, min(int(msg.get("limit", 1000)), MAX_PULL_LIMIT))
                    with eng:
                        ops = eng.get_new_operations(since_vector_clock=msg.get("since_vector_clock", {}))
                        has_more = len(ops) > limit
                        serialized = [serialize_operation(op) for op in ops[:limit]]
                        sync_operations_total.inc(len(serialized), op_type="ws_pull", status="sent")
                        await websocket.send_json({
                            "type": "pull_response",
                            "operations": serialized,
                            "count": len(serialized),
                            "has_more": has_more,
                            "server_vector_clock": eng.get_vector_clock(),
                        })
                elif mtype == "ack":
                    pass
                else:
                    await websocket.send_json({"type": "error", "message": f"Unknown message type: {mtype}"})
        except WebSocketDisconnect:
            pass
        finally:
            if device_id:
                node_ws_manager.disconnect(device_id)
            if eng is not None:
                eng.close()

    return node_app

