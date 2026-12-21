# syntax=docker/dockerfile:1

# =============================================================================
# Stage 1: Build pure-Rust core primitive binary + C-ABI cdylib (sqlite-sync-rs)
# =============================================================================
FROM rust:1.83-slim AS rust-builder

# rust:*-slim omits the C toolchain required to link binaries and cdylibs
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build/rust/sqlite-sync-rs
COPY rust/sqlite-sync-rs/Cargo.toml ./
COPY rust/sqlite-sync-rs/src ./src

RUN cargo test --release && cargo build --release

# =============================================================================
# Stage 2: Runtime image with Python sqlite-sync-core + Rust binary
# =============================================================================
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SQLITE_SYNC_DB_PATH=/data/sync_server.db \
    SQLITE_SYNC_NONCE_DB_PATH=/data/sync_nonces.db \
    SQLITE_SYNC_HOST=0.0.0.0 \
    SQLITE_SYNC_PORT=8000

WORKDIR /app

# Create non-root runtime user and persistent data directory
RUN groupadd --system sync && useradd --system --gid sync --home /app sync \
    && mkdir -p /data && chown -R sync:sync /data /app

# Copy package metadata and source, install sqlite-sync-core
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --upgrade pip && pip install ".[server]"

# Copy compiled Rust core binary AND in-process cdylib shared library from stage 1
COPY --from=rust-builder /build/rust/sqlite-sync-rs/target/release/sqlite-sync-rs /usr/local/bin/sqlite-sync-rs
COPY --from=rust-builder /build/rust/sqlite-sync-rs/target/release/libsqlite_sync_rs.so /usr/local/lib/libsqlite_sync_rs.so
RUN ldconfig || true

USER sync

VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import os, urllib.request; port=os.environ.get('SQLITE_SYNC_PORT','8000'); urllib.request.urlopen(f'http://127.0.0.1:{port}/sync/ready', timeout=3)"

CMD ["sh", "-c", "exec uvicorn sqlite_sync.transport.server:app --host ${SQLITE_SYNC_HOST:-0.0.0.0} --port ${SQLITE_SYNC_PORT:-8000}"]
