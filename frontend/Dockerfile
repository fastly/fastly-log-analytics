FROM node:26-slim@sha256:e4db4c914bf8ad241bd24804fc25d272d89bad97e68cdc8a1414862790a02c39 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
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
COPY frontend/ .

ENV NEXT_TELEMETRY_DISABLED=1

# BuildKit cache mount preserves Webpack + SWC caches across builds (keyed by
# source hash, compiler config, Next version, and NODE_ENV) and is excluded from
# the final runner stage. Prune via: docker buildx prune --filter type=exec.cachemount
RUN --mount=type=cache,target=/workspace/frontend/.next/cache npx next build && \
    if [ -d ".next/standalone/frontend" ]; then \
      cp -r .next/standalone/frontend/. .next/standalone/ && \
      rm -rf .next/standalone/frontend; \
    fi

FROM node:26-slim@sha256:e4db4c914bf8ad241bd24804fc25d272d89bad97e68cdc8a1414862790a02c39 AS runner

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' ca-certificates)" ge '20250419+deb13u1' \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1
ENV PORT=3000
ENV HOSTNAME="0.0.0.0"

RUN groupadd --gid 1001 nodejs && \
    useradd --uid 1001 --gid nodejs --create-home --shell /sbin/nologin nextjs

COPY --from=builder /workspace/frontend/public ./public
COPY --from=builder --chown=nextjs:nodejs /workspace/frontend/.next/standalone ./
COPY --from=builder --chown=nextjs:nodejs /workspace/frontend/.next/static ./.next/static

# Next.js may persist prerender results after startup. The standalone output
# does not include the build-time filesystem cache, so create a writable
# runtime cache directory explicitly before dropping privileges.
RUN mkdir -p .next/cache && chown -R nextjs:nodejs .next

USER nextjs

EXPOSE 3000

CMD ["node", "server.js"]
