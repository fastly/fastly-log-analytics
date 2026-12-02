# syntax=docker/dockerfile:1.4

# Reuse the gateway's pinned Go 1.27.3 toolchain rather than an older release binary.
FROM caddy:2.11.9-builder@sha256:3fddbec729442a56b942d4c9eaef1df80893dbf2cf5b86701bfae6aad1408eeb AS falco-builder
ARG FALCO_VERSION=2.3.0
ARG FALCO_SHA256=9a92e85dea65f1eebec5134f8921c21c98618e24966925a01c20dc6206b09519
RUN apk add --no-cache --upgrade 'ca-certificates>=20261020-r0' 'ca-certificates-bundle>=20261020-r0'
RUN wget -qO /tmp/falco.tar.gz "https://github.com/ysugimoto/falco/archive/refs/tags/v${FALCO_VERSION}.tar.gz" \
    && echo "${FALCO_SHA256}  /tmp/falco.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/falco.tar.gz -C /tmp \
    && rm -f /tmp/falco.tar.gz \
    && CGO_ENABLED=0 go build -C "/tmp/falco-${FALCO_VERSION}" -mod=readonly \
    -ldflags "-X main.version=${FALCO_VERSION}" -o /usr/local/bin/falco ./cmd/falco \
    && rm -rf "/tmp/falco-${FALCO_VERSION}" \
    && falco --version

# --- Build Stage ---
# python:3.13-slim-bookworm
FROM python:3.13-slim-bookworm@sha256:281d39ff02e3b389401586134ff9e6572954687822a58055ec07a60ded4e0b7f AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419~deb12u2' \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip install --no-cache-dir --upgrade pip==26.2.2

# Install uv (pinned by OCI index digest)
COPY --from=ghcr.io/astral-sh/uv:0.6.14@sha256:3362a526af7eca2fcd8604e6a07e873fb6e4286d8837cb753503558ce1213664 /uv /uvx /bin/

WORKDIR /app

# UV_LINK_MODE=copy: the cache mount and .venv are on different filesystems
# by BuildKit design, so uv can't hardlink between them. Explicit copy mode
# silences the warning (behavior is already copy-fallback today).
ENV UV_LINK_MODE=copy
ENV UV_HTTP_TIMEOUT=300

# Copy dependency files first
COPY pyproject.toml uv.lock ./

# Install dependencies into a virtual environment
# We use --frozen to ensure exact versions from uv.lock
# Cache mount keeps uv's downloaded wheel cache across builds — content-addressable
# by package hash, so a hit returns a hash-verified artifact identical to a fresh
# download. The cache is never copied into the final image.
# Bytecode compilation is intentionally NOT pre-done at build time — saves
# ~5-15s per build. Cost shifts to container startup (imports parse source
# instead of loading prebuilt .pyc), pushing health-ready by a few seconds;
# per-request latency is unchanged.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --no-dev --frozen --no-install-project

# --- Session scorer (Fastly Compute Wasm) ---
# Built from source here so every image carries a package matching its own
# commit; compute/scorer/pkg/ is gitignored and a hand-built tarball goes stale
# or goes missing on any host that only does a git checkout. Local non-Docker
# dev builds the same artifact with `make scorer-package`.
# rust:1.100-slim-bookworm (rustup installs compute/rust-toolchain.toml 1.96.0)
FROM rust:1.100-slim-bookworm@sha256:7c7d4eb4d05b7781187a327809466cfddf29753f6defdc3d19a0e291951b7a37 AS scorer-builder

ARG TARGETARCH
ARG FASTLY_CLI_VERSION=16.1.0
ARG FASTLY_CLI_SHA256_AMD64=48e8b1dcf9fbe44c21fac06e32c3f9f670c1e9c611776199bfe61990e6dbe7ad
ARG FASTLY_CLI_SHA256_ARM64=89f7f06e5f9fe5c2aa8e3f8dd45213caae4797bc41534ecdead04131d82baa0e

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates binaryen \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419~deb12u2' \
    && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    case "${TARGETARCH:-amd64}" in \
      amd64) sha="$FASTLY_CLI_SHA256_AMD64" ;; \
      arm64) sha="$FASTLY_CLI_SHA256_ARM64" ;; \
      *) echo "unsupported arch ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/fastly.tgz "https://github.com/fastly/cli/releases/download/v${FASTLY_CLI_VERSION}/fastly_v${FASTLY_CLI_VERSION}_linux-${TARGETARCH:-amd64}.tar.gz"; \
    echo "${sha}  /tmp/fastly.tgz" | sha256sum -c -; \
    tar -xzf /tmp/fastly.tgz -C /usr/local/bin fastly; \
    rm /tmp/fastly.tgz

WORKDIR /src/compute
COPY compute/rust-toolchain.toml ./rust-toolchain.toml
RUN rustup target add wasm32-wasip1

COPY compute/Cargo.toml compute/Cargo.lock ./
COPY compute/cloud/Cargo.toml ./cloud/Cargo.toml
RUN mkdir -p cloud/src && touch cloud/src/lib.rs && printf 'fn main() {}\n' > cloud/src/main.rs && printf 'fn main() {}\n' > cloud/src/test_server.rs
COPY compute/common ./common
COPY compute/scorer/Cargo.toml compute/scorer/fastly.toml ./scorer/
COPY compute/scorer/src ./scorer/src
COPY compute/scorer/fixtures ./scorer/fixtures

WORKDIR /src/compute/scorer
# Cache mounts keep the cargo registry and incremental target dir across
# builds; the final tarball is copied out of the mount before it ends.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/compute/target \
    fastly compute build --auto-yes \
    && cp pkg/session-scorer.tar.gz /session-scorer.tar.gz

# --- Production Stage ---
# python:3.13-slim-bookworm
FROM python:3.13-slim-bookworm@sha256:281d39ff02e3b389401586134ff9e6572954687822a58055ec07a60ded4e0b7f AS runner

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    FLA_PRODUCTION=1 \
    PATH="/app/.venv/bin:$PATH" \
    ARROW_DEFAULT_MEMORY_POOL=system

WORKDIR /app

# Install runtime dependencies (curl for healthcheck, libjemalloc2 for memory management).
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    libjemalloc2 \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419~deb12u2' \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip uninstall -y pip

# Verify the jemalloc preload resolves at build time, so a broken setup fails
# the BUILD instead of warning on every process at container start (LD_PRELOAD
# is set at the end of this stage). Use the bare soname (resolved via ldconfig)
# instead of an absolute multiarch path, so the SAME Dockerfile builds on amd64
# (prod) and arm64 (e.g. Apple-Silicon local dev). The absolute
# /usr/lib/x86_64-linux-gnu/... path only exists on amd64, so it produced a
# harmless-but-noisy "cannot be preloaded: ignored" on arm64. bookworm ships jemalloc 5.3.
RUN LD_PRELOAD=libjemalloc.so.2 python3 -c "print('jemalloc preload OK')"

# Falco binary copied from builder stage (no tar or download tools needed at runtime)
COPY --from=falco-builder /usr/local/bin/falco /usr/local/bin/falco

# Create a non-root runtime user so a foothold in the FastAPI process
# can't write outside its mounts. UID/GID 1000 matches the host owner
# of `/mnt/app-data/{configs,data}` on the GCE VM — bumping
# these requires `chown -R 1000:1000 /mnt/app-data/*` on the host
# OR the container hits "Permission denied" on every write.
# Keep --create-home so tools expecting $HOME (/home/app) work cleanly.
RUN groupadd --gid 1000 app \
 && useradd  --uid 1000 --gid 1000 --create-home --shell /sbin/nologin app

# Pre-create the volume mount targets and chown them to the app user.
# Without this, the first request fails with PermissionError because
# docker creates the bind-mount directories owned by root before the
# mount is applied, and our entrypoint can't write under them.
RUN mkdir -p /app/configs /app/data /app/compute/scorer \
 && chown -R app:app /app

# Copy the virtual environment from the builder
COPY --from=builder --chown=app:app /app/.venv /app/.venv

# Copy static assets, configuration, and helper scripts first.
# Placing these before backend/ preserves Docker layer caching across application code changes.
COPY --chown=app:app pyproject.toml README.md uv.lock ./
COPY --chown=app:app scripts/generate_openapi.py scripts/clickhouse_replay.py scripts/backfill_high_scale.py scripts/setup_pg_schema.py scripts/
# The optional delivery probe runs through the real container SDK/environment;
# production has no ./scripts bind mount. Copy only this public diagnostic CLI.
COPY --chown=app:app scripts/dev/verify_observability.py scripts/dev/
COPY --chown=app:app compute/scorer/matrix.default.json ./compute/scorer/matrix.default.json
COPY --from=scorer-builder --chown=app:app /session-scorer.tar.gz ./compute/scorer/pkg/session-scorer.tar.gz

# Copy shared catalogs and backend application source
COPY --chown=app:app catalog_data/ ./catalog_data/
COPY --chown=app:app backend/ ./backend/

# Route allocations through jemalloc so freed memory pages are returned to the OS
# on a short decay rather than held in glibc per-arena free lists.
# Set LD_PRELOAD here (late) so the build steps above don't run under a
# not-yet-installed preload. Bare soname (arch-portable via ldconfig).
ENV LD_PRELOAD=libjemalloc.so.2 \
    MALLOC_CONF=background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000

USER app

# Default container healthcheck
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -f http://localhost:8000/api/health || exit 1

# Expose the backend port
EXPOSE 8000

# Run the application
CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8000"]
