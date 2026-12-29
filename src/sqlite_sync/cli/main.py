import os
import sys
import typer
import uvicorn
import logging
import signal
import json
import time
from typing import Optional
from pathlib import Path
from rich.console import Console
from rich.table import Table

from sqlite_sync.engine import SyncEngine
from sqlite_sync.transport.http_transport import HTTPTransport
from sqlite_sync.scheduler import SyncScheduler
from sqlite_sync.log.operations import SyncOperation
from sqlite_sync.network.peer_discovery import UDPDiscovery, Peer, create_discovery

app = typer.Typer(help="SQLite Sync Core CLI")
console = Console()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("cli")

def get_engine(db_path: str) -> SyncEngine:
    if not os.path.exists(db_path) and "init" not in sys.argv:
        # Check if init is being called, if not, warn?
        # Actually init command handles creation.
        pass
    return SyncEngine(db_path)

@app.command()
def init(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    enable_tables: Optional[list[str]] = typer.Option(None, "--table", "-t", help="Tables to enable sync for")
):
    """Initialize a database for synchronization."""
    engine = SyncEngine(db_path)
    device_id = engine.initialize()
    console.print(f"[green]Initialized sync for {db_path}[/green]")
    console.print(f"Device ID: {device_id.hex()}")
    
    if enable_tables:
        with engine:
            for table in enable_tables:
                engine.enable_sync_for_table(table)
                console.print(f"Enabled sync for table: {table}")

@app.command()
def serve(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    host: str = typer.Option("0.0.0.0", help="Host to bind to"),
    port: int = typer.Option(8000, help="Port to bind to"),
    reload: bool = typer.Option(False, help="Enable auto-reload")
):
    """Start the HTTP sync server."""
    os.environ["SQLITE_SYNC_DB_PATH"] = db_path
    console.print(f"[bold green]Starting sync server on http://{host}:{port}[/bold green]")
    uvicorn.run("sqlite_sync.transport.server:app", host=host, port=port, reload=reload)

@app.command()
def sync(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    peer_url: str = typer.Argument(..., help="URL of peer to sync with"),
    interval: Optional[float] = typer.Option(None, "--interval", "-i", help="Run in background with interval (seconds)"),
    daemon: bool = typer.Option(False, "--daemon", "-d", help="Run as daemon with graceful shutdown"),
    auth_token: Optional[str] = typer.Option(None, help="Auth token")
):
    """Run synchronization (one-off, interval, or daemon mode)."""
    engine = SyncEngine(db_path)
    device_id = engine.initialize()  # Ensure initialized
    
    transport = HTTPTransport(peer_url, device_id, auth_token=auth_token)
    scheduler = SyncScheduler(engine, transport, interval_seconds=interval or 60.0)
    
    if daemon or interval:
        effective_interval = interval or 60.0
        console.print(f"[bold green]Starting sync daemon with {peer_url} (interval={effective_interval}s)[/bold green]")
        
        if daemon:
            # Daemon mode: run in background thread with signal handling
            stop_requested = [False]
            
            def handle_signal(signum, frame):
                console.print("\n[yellow]Shutdown signal received. Stopping gracefully...[/yellow]")
                stop_requested[0] = True
                scheduler.stop()
            
            # Register signal handlers
            signal.signal(signal.SIGINT, handle_signal)
            signal.signal(signal.SIGTERM, handle_signal)
            
            # Start scheduler in background thread
            scheduler.start(in_background=True)
            console.print("[green]Daemon started. Press Ctrl+C to stop.[/green]")
            
            # Keep main thread alive, waiting for signals
            try:
                while not stop_requested[0]:
                    time.sleep(1)
            except KeyboardInterrupt:
                pass
            finally:
                scheduler.stop()
                engine.close()
                console.print("[green]Daemon stopped.[/green]")
        else:
            # Run blocking with interval (original behavior)
            scheduler.start(in_background=False)
    else:
        console.print(f"Syncing with {peer_url}...")
        import asyncio
        try:
            asyncio.run(scheduler.sync_now())
            console.print("[green]Sync completed successfully[/green]")
        except Exception as e:
            console.print(f"[red]Sync failed: {e}[/red]")
            raise typer.Exit(code=1)


@app.command()
def status(db_path: str = typer.Argument(..., help="Path to SQLite database")):
    """Show synchronization status."""
    engine = SyncEngine(db_path)
    
    with engine:
        # Basic Info
        table = Table(title="Sync Status")
        table.add_column("Property", style="cyan")
        table.add_column("Value", style="magenta")
        
        table.add_row("Device ID", engine.device_id.hex())
        
        # Vector Clock
        vc = engine.get_vector_clock()
        vc_str = "\n".join([f"{k[:8]}...: {v}" for k, v in vc.items()])
        table.add_row("Vector Clock", vc_str or "Empty")
        
        # Unresolved Conflicts
        conflicts = engine.get_unresolved_conflicts()
        table.add_row("Unresolved Conflicts", str(len(conflicts)))

        # Audit Chain & License Summary
        from sqlite_sync.licensing import get_active_license

        audit_res = engine.verify_audit_integrity()
        table.add_row(
            "Audit Chain",
            f"{'VALID' if audit_res.valid else 'TAMPERED'} ({audit_res.sealed_count}/{audit_res.total_operations} sealed)",
        )
        lic = get_active_license()
        table.add_row("License", f"{lic.tier.value} ({lic.licensee})")
        
        console.print(table)
        
        if conflicts:
            conflict_table = Table(title="Conflicts")
            conflict_table.add_column("ID")
            conflict_table.add_column("Table")
            conflict_table.add_column("Detected At")
            
            for c in conflicts:
                conflict_table.add_row(
                    c.conflict_id.hex()[:8],
                    c.table_name,
                    str(c.detected_at)
                )
            console.print(conflict_table)

@app.command()
def resolve(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    conflict_id: Optional[str] = typer.Option(None, "--id", help="Conflict ID to resolve"),
    resolution: Optional[str] = typer.Option(None, "--strategy", help="Resolution strategy (local/remote)")
):
    """Resolve conflicts manually."""
    engine = SyncEngine(db_path)
    
    with engine:
        conflicts = engine.get_unresolved_conflicts()
        
        if not conflicts:
            console.print("[green]No unresolved conflicts found.[/green]")
            return

        if not conflict_id:
            # Show list if no ID provided
            status(db_path)
            conflict_id = typer.prompt("Enter conflict ID (or short hex) to resolve")
        
        # Find the conflict
        target = None
        for c in conflicts:
            if c.conflict_id.hex().startswith(conflict_id):
                target = c
                break
        
        if not target:
            console.print(f"[red]Conflict {conflict_id} not found.[/red]")
            raise typer.Exit(1)
            
        cid_hex = target.conflict_id.hex()
        
        if not resolution:
            console.print(f"\nResolving conflict in table [bold]{target.table_name}[/bold]")
            console.print(f"Conflict ID: {cid_hex}")
            console.print("1) Keep Local version")
            console.print("2) Accept Remote version")
            choice = typer.prompt("Choose resolution", type=int)
            resolution = "local" if choice == 1 else "remote"
            
        try:
            engine.resolve_conflict(cid_hex, resolution)
            console.print(f"[green]Conflict resolved using {resolution} strategy.[/green]")
        except Exception as e:
            console.print(f"[red]Resolution failed: {e}[/red]")
            raise typer.Exit(1)

@app.command()
def snapshot(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Output file")
):
    """Create a snapshot of the database."""
    engine = SyncEngine(db_path)
    with engine:
        snap = engine.create_snapshot()
        console.print(f"[green]Snapshot created: {snap.snapshot_id.hex()}[/green]")
        console.print(f"Rows: {snap.row_count}, Size: {snap.size_bytes} bytes")


# =============================================================================
# Peer Discovery Commands
# =============================================================================

PEERS_CONFIG_FILE = ".sqlite_sync_peers.json"


def load_peers_config() -> dict:
    """Load peers configuration from file."""
    if os.path.exists(PEERS_CONFIG_FILE):
        with open(PEERS_CONFIG_FILE, "r") as f:
            return json.load(f)
    return {"peers": []}


def save_peers_config(config: dict) -> None:
    """Save peers configuration to file."""
    with open(PEERS_CONFIG_FILE, "w") as f:
        json.dump(config, f, indent=2)


@app.command()
def peers(
    discover: bool = typer.Option(False, "--discover", help="Start discovery and show live peers"),
    auto_add: bool = typer.Option(False, "--auto-add", help="Discover peers and add to local config"),
    timeout: float = typer.Option(10.0, "--timeout", "-t", help="Discovery timeout in seconds"),
    port: int = typer.Option(8000, "--port", "-p", help="Local sync server port")
):
    """Discover and manage sync peers on the local network."""
    
    if discover or auto_add:
        # Start peer discovery
        console.print("[bold blue]Starting peer discovery...[/bold blue]")
        
        # Generate a temporary device ID for discovery
        import uuid
        device_id = uuid.uuid4().hex[:16]
        device_name = f"Discovery-{device_id[:8]}"
        
        discovery = create_discovery(
            device_id=device_id,
            device_name=device_name,
            sync_port=port
        )
        
        discovered_peers: list[Peer] = []
        
        def on_peer_discovered(peer: Peer):
            discovered_peers.append(peer)
            console.print(f"  [green]Found:[/green] {peer.device_name} at {peer.url}")
        
        discovery.on_peer_discovered(on_peer_discovered)
        discovery.start()
        
        console.print(f"[dim]Listening for {timeout} seconds...[/dim]")
        time.sleep(timeout)
        discovery.stop()
        
        if not discovered_peers:
            console.print("[yellow]No peers discovered on the local network.[/yellow]")
            return
        
        # Display discovered peers
        table = Table(title="Discovered Peers")
        table.add_column("Name", style="cyan")
        table.add_column("URL", style="magenta")
        table.add_column("Device ID", style="dim")
        
        for peer in discovered_peers:
            table.add_row(peer.device_name, peer.url, peer.device_id[:16] + "...")
        
        console.print(table)
        
        # Auto-add to config if requested
        if auto_add:
            config = load_peers_config()
            existing_ids = {p.get("device_id") for p in config["peers"]}
            
            added = 0
            for peer in discovered_peers:
                if peer.device_id not in existing_ids:
                    config["peers"].append({
                        "device_id": peer.device_id,
                        "device_name": peer.device_name,
                        "url": peer.url,
                        "host": peer.host,
                        "port": peer.port,
                        "transport": peer.transport,
                        "added_at": int(time.time())
                    })
                    added += 1
            
            save_peers_config(config)
            console.print(f"[green]Added {added} new peer(s) to config ({PEERS_CONFIG_FILE})[/green]")
    else:
        # Just show saved peers
        config = load_peers_config()
        
        if not config["peers"]:
            console.print("[yellow]No saved peers. Use --discover or --auto-add to find peers.[/yellow]")
            return
        
        table = Table(title="Saved Peers")
        table.add_column("Name", style="cyan")
        table.add_column("URL", style="magenta")
        table.add_column("Device ID", style="dim")
        
        for peer in config["peers"]:
            table.add_row(
                peer.get("device_name", "Unknown"),
                peer.get("url", ""),
                peer.get("device_id", "")[:16] + "..."
            )
        
        console.print(table)


# =============================================================================
# Schema Migration Commands
# =============================================================================

@app.command()
def migrate(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    table: str = typer.Option(..., "--table", "-t", help="Table to migrate"),
    add_column: Optional[str] = typer.Option(None, "--add-column", help="Column name to add"),
    column_type: str = typer.Option("TEXT", "--type", help="Column type (TEXT, INTEGER, REAL, BLOB)"),
    default: Optional[str] = typer.Option(None, "--default", "-d", help="Default value for new column"),
    show_pending: bool = typer.Option(False, "--pending", help="Show pending migrations")
):
    """Manage schema migrations that sync across peers."""
    from sqlite_sync.schema_evolution import SchemaManager
    
    engine = SyncEngine(db_path)
    
    with engine:
        sm = SchemaManager(engine.connection)
        
        if show_pending:
            # Show pending migrations
            current_version = sm.get_current_version()
            pending = sm.get_pending_migrations(0)
            
            if not pending:
                console.print("[green]No pending migrations[/green]")
                return
            
            mig_table = Table(title=f"Pending Migrations (Current Version: {current_version})")
            mig_table.add_column("ID", style="dim")
            mig_table.add_column("Type", style="cyan")
            mig_table.add_column("Table", style="magenta")
            mig_table.add_column("Column", style="yellow")
            mig_table.add_column("Version", style="green")
            
            for m in pending:
                mig_table.add_row(
                    m.migration_id.hex()[:12] + "...",
                    m.migration_type.value,
                    m.table_name,
                    m.column_name or "-",
                    f"{m.version_from} → {m.version_to}"
                )
            
            console.print(mig_table)
            return
        
        if add_column:
            # Add a new column
            console.print(f"[bold]Adding column '{add_column}' to table '{table}'[/bold]")
            
            try:
                migration = sm.add_column(
                    table_name=table,
                    column_name=add_column,
                    column_type=column_type,
                    default_value=default
                )
                
                console.print(f"[green]✓ Migration created: {migration.migration_id.hex()[:12]}...[/green]")
                console.print(f"  Type: {migration.migration_type.value}")
                console.print(f"  Version: {migration.version_from} → {migration.version_to}")
                console.print(f"\n[dim]This migration will sync to other peers automatically.[/dim]")
                
            except Exception as e:
                console.print(f"[red]Migration failed: {e}[/red]")
                raise typer.Exit(1)
        else:
            console.print("[yellow]No migration action specified. Use --add-column or --pending[/yellow]")


# =============================================================================
# CLI Consistency - Aliases
# =============================================================================

@app.command()
def start(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    name: Optional[str] = typer.Option(None, "--name", "-n", help="Device name for network discovery"),
    tables: Optional[list[str]] = typer.Option(None, "--table", "-t", help="Tables to enable sync for"),
    host: str = typer.Option("0.0.0.0", "--host", help="Host to bind to"),
    port: int = typer.Option(8000, "--port", "-p", help="Port to bind to"),
    auto_discover: bool = typer.Option(True, "--auto-discover/--no-discover", help="Enable P2P discovery"),
    sync_interval: float = typer.Option(30.0, "--interval", "-i", help="Sync interval in seconds"),
    daemon: bool = typer.Option(False, "--daemon", "-d", help="Run as background daemon"),
    secret: Optional[str] = typer.Option(None, "--secret", "-s", help="Shared secret for auth (env: SQLITE_SYNC_SIGNING_SECRET)")
):
    """
    Start a full sync node with server, discovery, and background sync.
    
    This is the turn-key command that starts everything:
    - HTTP/WebSocket sync server
    - P2P peer discovery (if enabled)
    - Background sync scheduler
    - Auto-sync for specified tables
    
    Example:
        sqlite-sync start app.db --name Device-A --table tasks --table users
    """
    import asyncio
    import socket
    
    # Set environment variable for secret if provided
    if secret:
        os.environ["SQLITE_SYNC_SIGNING_SECRET"] = secret
    else:
        # Fallback to existing env var or default
        secret = os.environ.get("SQLITE_SYNC_SIGNING_SECRET", "change-me-in-production")
    
    # Generate device name if not provided
    device_name = name or f"{socket.gethostname()}-{port}"
    
    console.print(f"[bold green]Starting Sync Node: {device_name}[/bold green]")
    console.print(f"Database: {db_path}")
    console.print(f"Server: http://{host}:{port}")
    console.print(f"Auto-discovery: {'Enabled' if auto_discover else 'Disabled'}")
    console.print(f"Sync interval: {sync_interval}s")
    
    try:
        from sqlite_sync.ext.node import SyncNode
        
        # Create the full sync node
        node = SyncNode(
            db_path=db_path,
            device_name=device_name,
            port=port,
            enable_discovery=auto_discover,
            sync_interval=sync_interval,
            auth_token=secret
        )
        
        # Enable sync for specified tables
        if tables:
            for table in tables:
                node.enable_sync_for_table(table)
                console.print(f"  [cyan]✓ Sync enabled for table: {table}[/cyan]")
        
        console.print(f"\n[green]Node ready! Device ID: {node.device_id.hex()[:16]}...[/green]")
        console.print("[dim]Press Ctrl+C to stop[/dim]\n")
        
        # Run the node
        async def run_node():
            await node.start()
            
            # Keep running until interrupted
            try:
                while True:
                    await asyncio.sleep(1)
            except asyncio.CancelledError:
                pass
            finally:
                await node.stop()
        
        try:
            asyncio.run(run_node())
        except KeyboardInterrupt:
            console.print("\n[yellow]Shutting down...[/yellow]")
            asyncio.run(node.stop())
            console.print("[green]Node stopped.[/green]")
            
    except ImportError as e:
        # Fallback to simple serve if SyncNode dependencies are missing
        console.print(f"[yellow]SyncNode not available ({e}), falling back to simple server[/yellow]")
        serve(db_path=db_path, host=host, port=port, reload=False)


@app.command()
def mcp(
    db_path: str = typer.Argument(..., help="Path to SQLite database to expose via MCP stdio"),
):
    """Run the Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio for AI agents."""
    from sqlite_sync.mcp_server import SyncMCPServer

    SyncMCPServer(db_path).serve_stdio()


@app.command("license")
def license_info(
    key: Optional[str] = typer.Option(None, "--key", help="Commercial SSLC/SSLC2 license key to verify"),
    pubkey: Optional[str] = typer.Option(None, "--pubkey", help="Ed25519 public key (hex) for SSLC2 verification"),
    secret: Optional[str] = typer.Option(None, "--secret", help="HMAC signing secret for legacy SSLC verification"),
):
    """Display active license tier (AGPL-3.0 Community or verified Commercial License)."""
    from sqlite_sync.licensing import get_active_license, verify_license

    info = (
        verify_license(key, signing_secret=secret, public_key=pubkey)
        if key
        else get_active_license()
    )
    console.print_json(data=info.to_dict())
    if key and not info.valid:
        raise typer.Exit(code=1)


@app.command("issue-license")
def issue_license_cmd(
    licensee: str = typer.Option(..., "--licensee", help="Customer / organization legal name"),
    tier: str = typer.Option("startup", "--tier", help="Commercial tier: startup or enterprise"),
    license_id: Optional[str] = typer.Option(None, "--id", help="Unique license ID (auto-generated if omitted)"),
    days: int = typer.Option(365, "--days", help="Validity duration in days (0 = perpetual)"),
    max_nodes: Optional[int] = typer.Option(None, "--max-nodes", help="Optional maximum synced node cap"),
    extra_feature: Optional[list[str]] = typer.Option(None, "--extra-feature", help="Extra feature flag(s)"),
    ed25519_seed: Optional[str] = typer.Option(
        None,
        "--ed25519-seed",
        help="32-byte hex Ed25519 private seed (or SQLITE_SYNC_LICENSE_ED25519_SEED)",
    ),
    secret: Optional[str] = typer.Option(
        None,
        "--secret",
        help="Legacy HMAC-SHA256 signing secret (or SQLITE_SYNC_LICENSE_SECRET)",
    ),
    out: Optional[str] = typer.Option(None, "--out", "-o", help="Optional JSON file path to write license bundle"),
):
    """Issue a signed offline commercial license token (SSLC2 Ed25519 or SSLC HMAC)."""
    import uuid
    from sqlite_sync import rust_backend
    from sqlite_sync.licensing import LicenseTier, issue_license, issue_license_ed25519

    try:
        resolved_tier = LicenseTier(tier.strip().lower())
    except ValueError:
        console.print(f"[red]Invalid tier '{tier}'. Use 'startup' or 'enterprise'.[/red]")
        raise typer.Exit(code=1)
    if resolved_tier == LicenseTier.COMMUNITY:
        console.print("[red]Community tier is AGPL-3.0 and does not use commercial keys. Use 'startup' or 'enterprise'.[/red]")
        raise typer.Exit(code=1)

    resolved_id = license_id or f"lic-{uuid.uuid4().hex[:12]}"
    expires_at = (int(time.time()) + (days * 86400)) if days > 0 else None
    seed_val = ed25519_seed or os.environ.get("SQLITE_SYNC_LICENSE_ED25519_SEED")
    secret_val = secret or os.environ.get("SQLITE_SYNC_LICENSE_SECRET")

    pub_hex: Optional[str] = None
    if seed_val:
        token = issue_license_ed25519(
            licensee=licensee,
            tier=resolved_tier,
            ed25519_seed=seed_val.strip(),
            license_id=resolved_id,
            expires_at=expires_at,
            max_nodes=max_nodes,
            extra_features=extra_feature,
        )
        pub_hex = rust_backend.ed25519_public_key(seed_val.strip()).hex()
        alg = "Ed25519"
    elif secret_val:
        token = issue_license(
            licensee=licensee,
            tier=resolved_tier,
            signing_secret=secret_val,
            license_id=resolved_id,
            expires_at=expires_at,
            max_nodes=max_nodes,
            extra_features=extra_feature,
        )
        alg = "HMAC-SHA256"
    else:
        console.print("[red]Provide --ed25519-seed (recommended) or --secret to sign the license.[/red]")
        raise typer.Exit(code=1)

    payload = {
        "license_id": resolved_id,
        "licensee": licensee,
        "tier": resolved_tier.value,
        "algorithm": alg,
        "expires_at": expires_at,
        "max_nodes": max_nodes,
        "token": token,
        "public_key_hex": pub_hex,
    }
    if out:
        with open(out, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
    console.print_json(data=payload)


@app.command("keygen")
def keygen():
    """Generate a fresh RFC 8032 Ed25519 keypair (hex seed + public key)."""
    from sqlite_sync import rust_backend

    seed, pub = rust_backend.ed25519_generate_keypair()
    console.print_json(data={
        "seed_hex": seed.hex(),
        "public_key_hex": pub.hex(),
        "provider": rust_backend.get_ed25519_provider(),
    })


@app.command("backup")
def backup(
    src_db: str = typer.Argument(..., help="Source SQLite database (safe while live in WAL mode)"),
    dst_db: str = typer.Argument(..., help="Destination backup database path"),
):
    """Create a crash-safe hot backup using SQLite's online backup API and verify integrity."""
    import sqlite3

    if not os.path.isfile(src_db):
        console.print(f"[red]Source database not found: {src_db}[/red]")
        raise typer.Exit(code=1)

    dst_parent = os.path.dirname(os.path.abspath(dst_db))
    os.makedirs(dst_parent, exist_ok=True)
    tmp_dst = f"{dst_db}.tmp"

    src_conn = sqlite3.connect(src_db)
    dst_conn = sqlite3.connect(tmp_dst)
    try:
        src_conn.backup(dst_conn)
        check = dst_conn.execute("PRAGMA integrity_check").fetchone()
        if not check or check[0] != "ok":
            raise RuntimeError(f"Backup integrity check failed: {check}")
    except Exception as exc:
        dst_conn.close()
        src_conn.close()
        if os.path.exists(tmp_dst):
            os.remove(tmp_dst)
        console.print(f"[red]Backup failed: {exc}[/red]")
        raise typer.Exit(code=1)
    finally:
        dst_conn.close()
        src_conn.close()

    os.replace(tmp_dst, dst_db)
    console.print_json(data={"status": "ok", "backup_path": dst_db, "integrity_check": "ok"})


@app.command()
def audit(
    db_path: str = typer.Argument(..., help="Path to SQLite database"),
    verify: bool = typer.Option(False, "--verify", help="Seal pending ops and verify SHA-256 audit chain"),
    export: Optional[str] = typer.Option(None, "--export", "-o", help="Export compliance certificate JSON to path"),
    secret: Optional[str] = typer.Option(None, "--secret", "-s", help="Optional HMAC-SHA256 signing secret"),
    ed25519_seed: Optional[str] = typer.Option(None, "--ed25519-seed", help="32-byte hex Ed25519 seed for asymmetric signing"),
    anchor_out: Optional[str] = typer.Option(None, "--anchor-out", help="Append signed external anchor receipt JSONL to path"),
    anchor_file: Optional[str] = typer.Option(None, "--anchor-file", help="Verify audit chain against external anchor JSON/JSONL file"),
    pubkey: Optional[str] = typer.Option(None, "--pubkey", help="Expected 32-byte hex Ed25519 public key for anchor verification"),
):
    """Verify, anchor externally, or export tamper-evident cryptographic audit certificates."""
    engine = SyncEngine(db_path)
    with engine:
        engine.initialize()
        if anchor_out and not export:
            receipt = engine.anchor_audit_chain(
                anchor_path=anchor_out, ed25519_seed=ed25519_seed
            )
            console.print_json(data=receipt)
            return
        if anchor_file:
            res = engine.verify_audit_anchor(
                anchor_file, expected_public_key=pubkey
            ).to_dict()
            console.print_json(data=res)
            if not res["valid"]:
                raise typer.Exit(code=1)
            return
        if export:
            anchor = (
                engine.anchor_audit_chain(
                    anchor_path=anchor_out, ed25519_seed=ed25519_seed
                )
                if anchor_out
                else None
            )
            cert = engine.export_compliance_report(
                signing_secret=secret,
                ed25519_seed=ed25519_seed,
                anchor_receipt=anchor,
            )
            with open(export, "w", encoding="utf-8") as fh:
                json.dump(cert, fh, indent=2)
            console.print(f"[green]Compliance report written to {export}[/green]")
            if not cert["verification"]["valid"]:
                raise typer.Exit(code=1)
            return
        newly_sealed = engine.seal_audit_chain()
        res = engine.verify_audit_integrity().to_dict()
        res["newly_sealed"] = newly_sealed
        console.print_json(data=res)
        if not res["valid"]:
            raise typer.Exit(code=1)


def main():
    app()


if __name__ == "__main__":
    main()
