"""
node.py - High-level Sync Node orchestrator.

Integrates SyncEngine, the unified FastAPI HTTP/WebSocket server, UDP P2P
discovery, and MultiPeerSyncManager into a single component with clean
startup readiness and graceful shutdown.
"""

import asyncio
import logging
import threading
import time
from typing import Optional

import uvicorn

from sqlite_sync.engine import SyncEngine
from sqlite_sync.ext.sync_loop import SyncLoopConfig
from sqlite_sync.network.peer_discovery import create_discovery, PeerManager
from sqlite_sync.ext.network_manager import MultiPeerSyncManager
from sqlite_sync.transport.server import create_node_app

logger = logging.getLogger(__name__)


class SyncNode:
    """
    Unified Production Sync Node.

    Orchestrates:
    - SyncEngine (atomic trigger capture, conflict resolution, invariants)
    - Unified FastAPI HTTP + WebSocket Server (HMAC / API-key RBAC, /ready, /metrics, /ws/sync)
    - UDP P2P Discovery (with thread-safe asyncio callback bridge)
    - Multi-Peer Sync Manager (bidirectional push/pull with all peers)
    """

    def __init__(
        self,
        db_path: str,
        device_name: str,
        port: int = 8080,
        host: str = "0.0.0.0",
        enable_discovery: bool = True,
        sync_interval: float = 30.0,
        auth_token: Optional[str] = None,
        conflict_resolver: Optional[object] = None,
        nonce_db_path: Optional[str] = None,
        auth_db_path: Optional[str] = None,
    ):
        self.engine = SyncEngine(db_path, conflict_resolver=conflict_resolver)
        self.db_path = db_path
        self.device_id = self.engine.initialize()
        self.device_name = device_name
        self.host = host
        self.port = port
        self.enable_discovery = enable_discovery
        self.sync_interval = sync_interval
        self.auth_token = auth_token
        self.conflict_resolver = conflict_resolver
        self.nonce_db_path = nonce_db_path or f"{db_path}.nonces.db"
        self.auth_db_path = auth_db_path

        self.discovery = create_discovery(
            device_id=self.device_id.hex(),
            device_name=device_name,
            sync_port=port,
        )
        self.peer_manager = PeerManager(self.discovery)
        self.sync_manager = MultiPeerSyncManager(
            engine=self.engine,
            discovery=self.discovery,
            config=SyncLoopConfig(interval_seconds=sync_interval),
            auth_token=auth_token,
            api_key=auth_token if (auth_token and auth_token.startswith("ssk_")) else None,
        )

        self._app = create_node_app(
            db_path=self.db_path,
            signing_secret=self.auth_token or "change-me-in-production",
            server_device_id=self.device_id,
            nonce_db_path=self.nonce_db_path,
            auth_db_path=self.auth_db_path,
            conflict_resolver=self.conflict_resolver,
            require_auth=bool(self.auth_token),
        )
        self._uvicorn_server: Optional[uvicorn.Server] = None
        self._server_thread: Optional[threading.Thread] = None
        self._running = False

    async def start(self, wait_ready_timeout: float = 5.0):
        """Start unified FastAPI server, discovery, and multi-peer sync."""
        if self._running:
            return
        self._running = True

        config = uvicorn.Config(
            self._app,
            host=self.host,
            port=self.port,
            log_level="warning",
        )
        self._uvicorn_server = uvicorn.Server(config)
        self._server_thread = threading.Thread(
            target=self._uvicorn_server.run,
            daemon=True,
        )
        self._server_thread.start()

        deadline = time.monotonic() + wait_ready_timeout
        while not self._uvicorn_server.started and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

        if self._uvicorn_server.started:
            logger.info(f"Unified FastAPI Sync Server listening on {self.host}:{self.port}")
        else:
            logger.warning(f"Server on {self.host}:{self.port} did not report started within {wait_ready_timeout}s")

        if self.enable_discovery:
            self.discovery.start()
            logger.info("P2P Discovery active")

        if self.sync_manager:
            await self.sync_manager.start()
            logger.info(f"Multi-Peer Sync active (polling interval: {self.sync_interval}s)")

        logger.info(f"SyncNode '{self.device_name}' ({self.device_id.hex()[:8]}...) ready.")

    async def stop(self):
        """Graceful shutdown of sync loops, discovery, and uvicorn server."""
        self._running = False
        if self.sync_manager:
            await self.sync_manager.stop()
        if self.discovery:
            self.discovery.stop()
        if self._uvicorn_server is not None:
            self._uvicorn_server.should_exit = True
        if self._server_thread is not None:
            self._server_thread.join(timeout=5.0)
            self._server_thread = None
        logger.info(f"SyncNode '{self.device_name}' shut down.")

    def enable_sync_for_table(self, table_name: str):
        """Registers a table for automatic synchronization."""
        self.engine.enable_sync_for_table(table_name)
