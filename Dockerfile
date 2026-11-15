# syntax=docker/dockerfile:1.7
#
# Multi-stage build for `rust-socket`. The first stage caches the dependency
# graph by compiling a stub `main.rs` against the real `Cargo.toml`/`Cargo.lock`,
# so subsequent rebuilds only recompile this crate, not all 200 deps.
#
# Final image is `gcr.io/distroless/cc-debian12:nonroot` — ~25 MB, no shell,
# no package manager, no setuid binaries. Add tools yourself if you need them.

# ── 1. Cache deps ─────────────────────────────────────────────────────────────
FROM rust:1.95-slim-bookworm AS chef
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
# Stub out src/ so cargo can resolve the dep graph without touching real code.
RUN mkdir -p src && \
    echo 'fn main() {}' > src/main.rs && \
    echo '' > src/lib.rs && \
    echo 'fn main() {}' > build.rs && \
    cargo build --release && \
    rm -rf src build.rs target/release/deps/rust_socket* target/release/rust-socket* \
           target/release/build/rust-socket-*

# ── 2. Build the real binary ──────────────────────────────────────────────────
FROM chef AS builder
# .git isn't in the build context; pass the commit for /version:
#   docker build --build-arg GIT_SHA=$(git rev-parse --short HEAD) .
ARG GIT_SHA=""
ENV GIT_SHA=${GIT_SHA}
COPY --from=planner /app/target /app/target
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY tests ./tests
# `--locked` ensures the build matches the committed Cargo.lock exactly.
RUN cargo build --release --locked --bin rust-socket && \
    strip target/release/rust-socket

# ── 3. Runtime ────────────────────────────────────────────────────────────────
FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
WORKDIR /app
COPY --from=builder /app/target/release/rust-socket /usr/local/bin/rust-socket

# 6001 = WebSocket + REST + dashboard
EXPOSE 6001

# distroless/nonroot defaults to UID 65532. The server doesn't need root.
USER nonroot

# `tini` would be nice for PID 1 signal handling but distroless doesn't ship
# it. The server installs its own SIGTERM/SIGINT handler in main.rs, so PID 1
# behaviour is correct without it.
ENTRYPOINT ["/usr/local/bin/rust-socket"]
