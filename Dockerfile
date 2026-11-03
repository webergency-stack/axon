# Multi-Stage Multi-Arch Dockerfile for Axon Universal Message Queue
# Supports: linux/amd64 (Intel), linux/arm64 (ARM)

# -------------------------------------------------------------
# Stage 1: Builder
# -------------------------------------------------------------
FROM rust:bookworm AS builder

WORKDIR /usr/src/axon

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy workspace manifests
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY config ./config

# Build release binaries for axon-server and axon-cli
RUN cargo build --release -p axon-server -p axon-cli && \
    strip target/release/axon-server target/release/axon-cli

# -------------------------------------------------------------
# Stage 2: Minimal Runtime Container
# -------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

# Install basic runtime necessities (certificates for TLS, curl for healthchecks)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create unprivileged service user and group
RUN groupadd -g 10001 axon && \
    useradd -u 10001 -g axon -s /bin/false -d /var/lib/axon axon

# Create directories
RUN mkdir -p /etc/axon /var/lib/axon/data /var/log/axon && \
    chown -R axon:axon /etc/axon /var/lib/axon /var/log/axon

# Copy binaries and default production config
COPY --from=builder /usr/src/axon/target/release/axon-server /usr/local/bin/axon-server
COPY --from=builder /usr/src/axon/target/release/axon-cli /usr/local/bin/axon-cli
COPY config/axon.production.toml /etc/axon/axon.toml
RUN chown axon:axon /etc/axon/axon.toml

# Expose broker ports:
# 8883 - High-Throughput Micro-Batch Connector (TCP)
# 8884 - Low-Bandwidth IoT / Mobile Connector (TCP)
# 8885 - WebSocket Gateway
# 8886 - HTTP Metrics, Health & Web Dashboard
# 9101 - Multi-Raft Cluster Consensus Peer Port
EXPOSE 8883 8884 8885 8886 9101

# Switch to non-root user
USER axon
WORKDIR /var/lib/axon

VOLUME ["/var/lib/axon/data"]

# Healthcheck hitting embedded HTTP health endpoint
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -f http://127.0.0.1:8886/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/axon-server"]
CMD ["/etc/axon/axon.toml"]
