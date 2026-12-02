# --- Build Stage ---
# node:26-slim (Debian 13 trixie)
FROM node:26-slim@sha256:e4db4c914bf8ad241bd24804fc25d272d89bad97e68cdc8a1414862790a02c39 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends 'ca-certificates=20250419+deb13u1' \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419+deb13u1' \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace/frontend

# No build deps required: every package in package-lock.json with an install
# script ships prebuilt linux binaries (sharp via @img/sharp-libvips-linux-*,
# unrs-resolver via @unrs/resolver-binding-linux-*-gnu) or is darwin-only
# (fsevents). If a future dep needs node-gyp, reinstate `python3 make g++`.

ENV NODE_OPTIONS="--max_old_space_size=4096"
ENV NEXT_MEMORY_LIMIT=4096
COPY frontend/package.json frontend/package-lock.json ./
# Cache mount keeps npm's tarball cache across builds — entries are keyed by the
# SHA-512 integrity hash from package-lock.json and verified before extraction,
# so a hit returns the same bytes as a fresh download. node_modules itself is
# still rebuilt from scratch by `npm ci`.
RUN --mount=type=cache,target=/root/.npm npm ci

# Copy shared catalogs alongside the workspace root (next.config.ts sets turbopack.root one level up)
COPY catalog_data/ /workspace/catalog_data/
# Copy frontend source including pre-generated openapi.json and types/api.generated.ts
# (kept in sync and drift-checked by pre-commit and CI).
COPY frontend/ .

ENV NEXT_TELEMETRY_DISABLED=1

# Single-pass build. The previous two-pass pattern existed to inject
# build-time-generated <link rel="modulepreload"> tags into SSG'd HTML
# for plotly chunks. The layout-level consumer was removed in the P-2
# audit (chunk warm-up moved client-side to PlotlyPrewarm/MapPrewarm
# with an IntersectionObserver gate), so the second pass + the
# preload-manifest script produced no observable runtime effect.
# Cache mount keeps Webpack's filesystem cache + SWC's compiled-module
# cache across builds. Entries are keyed by source content hash,
# compiler config hash, Next/Webpack version, and NODE_ENV, so any
# source or config change invalidates the affected entries. The cache
# mount is stripped from the final image (only .next/standalone and
# .next/static are copied to the runner stage). If a build ever
# produces unexpected output, nuking the cache is the first diagnostic:
# `docker buildx prune --filter type=exec.cachemount`.
RUN --mount=type=cache,target=/workspace/frontend/.next/cache npx next build

# --- Production Stage ---
# node:26-slim (Debian 13 trixie)
FROM node:26-slim@sha256:e4db4c914bf8ad241bd24804fc25d272d89bad97e68cdc8a1414862790a02c39 AS runner

RUN apt-get update && apt-get install -y --no-install-recommends 'ca-certificates=20250419+deb13u1' \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419+deb13u1' \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1
ENV PORT=3000
ENV HOSTNAME="0.0.0.0"

RUN groupadd --gid 1001 nodejs && \
    useradd --uid 1001 --gid nodejs nextjs

COPY --from=builder /workspace/frontend/public ./public
COPY --from=builder --chown=nextjs:nodejs /workspace/frontend/.next/standalone ./
COPY --from=builder --chown=nextjs:nodejs /workspace/frontend/.next/static ./.next/static

RUN if [ -d "frontend" ]; then \
      cp -r frontend/. . && \
      rm -rf frontend && \
      chown -R nextjs:nodejs . ; \
    fi

# Next.js may persist prerender results after startup. The standalone output
# does not include the build-time filesystem cache, so create a writable
# runtime cache directory explicitly before dropping privileges.
RUN mkdir -p .next/cache && chown -R nextjs:nodejs .next

USER nextjs

EXPOSE 3000

CMD ["node", "server.js"]
