import hmac
import os
import logging
import threading
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import List, Optional, Dict, Any
from fastapi import FastAPI, HTTPException, Depends, Header, Request, status, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel

from sqlite_sync.config import MAX_BUNDLE_OPERATIONS
from sqlite_sync.engine import SyncEngine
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
MAX_PULL_LIMIT = 10_000


class SlidingWindowRateLimiter:
    """Thread-safe per-key sliding-window rate limiter (requests per minute)."""

    def __init__(self, requests_per_minute: int = 600):
        self.rpm = max(1, requests_per_minute)
        self._hits: Dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, key: str) -> tuple[bool, int]:
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            bucket = self._hits[key]
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self.rpm:
                retry_after = max(1, int(60.0 - (now - bucket[0])))
                return False, retry_after
            bucket.append(now)
            return True, 0


rate_limiter = SlidingWindowRateLimiter(RATE_LIMIT_RPM)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if SYNC_ENV == "production" and SIGNING_SECRET == "change-me-in-production":
        raise RuntimeError(
            "Refusing to start in production with default SQLITE_SYNC_SIGNING_SECRET"
        )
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


app = FastAPI(title="SQLite Sync Server", lifespan=lifespan)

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
    x_sync_device_id: str = Header(..., alias="X-Sync-Device-Id"),
    x_sync_timestamp: str = Header(..., alias="X-Sync-Timestamp"),
    x_sync_nonce: str = Header(..., alias="X-Sync-Nonce"),
    x_sync_signature: str = Header(..., alias="X-Sync-Signature"),
):
    """
    Verify request signature and replay protection.
    
    All state-changing endpoints must use this dependency.
    """
    try:
        # 0. Rate limiting
        allowed, retry_after = rate_limiter.allow(x_sync_device_id)
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )

        # 1. Read raw body
        body_bytes = await request.body()
        
        # 2. Reconstruct SignedBundle
        # We assume the signature type is HMAC for now as per minimal config
        bundle = SignedBundle(
            bundle_data=body_bytes,
            signature=bytes.fromhex(x_sync_signature),
            device_id=bytes.fromhex(x_sync_device_id),
            timestamp=int(x_sync_timestamp),
            nonce=bytes.fromhex(x_sync_nonce),
            signature_type="hmac"
        )
        
        # 3. Verify
        # We reuse the global SIGNING_SECRET for all devices (shared secret model)
        # In a more advanced setup, we'd lookup per-device keys.
        if not security_manager.verify_signature(bundle):
            logger.warning(f"Invalid signature from {x_sync_device_id}")
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid signature or replay detected"
            )
            
        return True
        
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
    return PlainTextResponse(
        content=get_registry().export_prometheus(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )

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


@app.post("/sync/push", dependencies=[Depends(verify_request)])
async def push_operations(
    request: PushRequest,
    x_sync_device_id: str = Header(..., alias="X-Sync-Device-Id"),
    engine: SyncEngine = Depends(get_engine),
):
    """Receive operations from a client."""
    try:
        if not hmac.compare_digest(request.device_id.lower(), x_sync_device_id.lower()):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Device ID mismatch",
            )
        if len(request.operations) > MAX_BUNDLE_OPERATIONS:
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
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

@app.post("/sync/pull", dependencies=[Depends(verify_request)])
async def pull_operations(
    request: PullRequest,
    x_sync_device_id: str = Header(..., alias="X-Sync-Device-Id"),
    engine: SyncEngine = Depends(get_engine),
):
    """Send operations to a client."""
    try:
        if not hmac.compare_digest(request.device_id.lower(), x_sync_device_id.lower()):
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
                
                # Constant-time mandatory shared-secret verification
                if not hmac.compare_digest(auth_token.encode(), SIGNING_SECRET.encode()):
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
                if not engine:
                    engine = get_engine()
                
                operations_data = message.get("operations", [])
                if len(operations_data) > MAX_BUNDLE_OPERATIONS:
                    await websocket.send_json({
                        "type": "error",
                        "message": f"Batch exceeds max limit of {MAX_BUNDLE_OPERATIONS} operations"
                    })
                    continue
                ops = [deserialize_operation(op) for op in operations_data]
                
                with engine:
                    raw_dev_id = message.get("device_id") or device_id or "0" * 32
                    try:
                        source_device_id = bytes.fromhex(raw_dev_id)
                        if len(source_device_id) != 16:
                            raise ValueError("device_id must be 16 bytes")
                    except (ValueError, TypeError):
                        source_device_id = b"\x00" * 16
                    result = engine.apply_batch(ops, source_device_id)
                    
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
                    
                    await websocket.send_json({
                        "type": "pull_response",
                        "operations": serialized_ops,
                        "count": len(serialized_ops),
                        "has_more": has_more,
                        "server_vector_clock": engine.get_vector_clock()
                    })
            
            # Handle conflict resolution
            elif msg_type == "conflict":
                if not engine:
                    engine = get_engine()
                
                conflict_id = message.get("conflict_id")
                resolution = message.get("resolution")  # "local" or "remote"
                
                try:
                    with engine:
                        engine.resolve_conflict(conflict_id, resolution)
                        await websocket.send_json({
                            "type": "conflict_response",
                            "status": "resolved",
                            "conflict_id": conflict_id
                        })
                except Exception as e:
                    await websocket.send_json({
                        "type": "error",
                        "message": f"Conflict resolution failed: {e}"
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

