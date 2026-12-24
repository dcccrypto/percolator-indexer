# Lean indexer image (src/lean/service.ts). Separate from the root Dockerfile / railway.toml, which serve the v2.2 Railway indexer.
# Same base as the Lean keeper image: node 25.6.1-slim pinned by the multi-arch index digest (linux/amd64 + linux/arm64; bump tag and digest together).
# Built for both architectures by .github/workflows/lean-image.yml (one native runner each, then one manifest list under the SHA tag).
# Runs with a read-only root filesystem: the only writable paths are the volumes /data (SQLite + WAL) and /tmp. Secrets are read-only files under /run/secrets.
FROM node:25.6.1-slim@sha256:34d76bac75fba8eea764d3b79b05be7a77fa0651d7b956b011b4a55837fdbc02

RUN apt-get update && apt-get install -y --no-install-recommends bash ca-certificates tini \
 && rm -rf /var/lib/apt/lists/* \
 && npm install -g pnpm@10.33.0

WORKDIR /app
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY vendor/ vendor/
# tsx is a devDependency here, so the full tree is installed (the service runs from source: tsx src/lean/service.ts)
RUN pnpm install --frozen-lockfile

COPY tsconfig.json ./
COPY src/ src/
COPY deploy/lean/entry.sh deploy/lean/entry.sh
COPY deploy/lean/obs/obs.mjs deploy/lean/obs/obs.mjs

# non-root; /data holds the SQLite file (lean.sqlite); the RPC key is mounted as a file, never baked in
RUN useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin lean \
 && mkdir -p /data /config && chown lean:lean /data \
 && chmod 0755 deploy/lean/entry.sh
USER lean

LABEL org.opencontainers.image.source="https://github.com/dcccrypto/percolator-indexer" org.opencontainers.image.description="Percolator Lean indexer (SQLite on /data, history API, /health)"
# GIT_SHA: the commit the image is built from; it names the Sentry release (OBS_RELEASE_SHA). Passed last so it does not bust the layers above.
ARG GIT_SHA=unknown
ENV NODE_ENV=production \
    OBS_RELEASE_SHA=$GIT_SHA \
    TSX_DISABLE_CACHE=1 \
    NODE_NO_WARNINGS=1 \
    LEAN_DB=/data/lean.sqlite \
    LEAN_STACK_MANIFEST=/config/stack-manifest.public.json \
    LEAN_INDEXER_HOST=0.0.0.0 \
    INDEXER_PORT=8791
VOLUME ["/data"]
EXPOSE 8791

# /health is served by the service itself (503 when no poll pass completed for 5 min)
HEALTHCHECK --interval=30s --timeout=5s --start-period=90s --retries=3 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:'+(process.env.INDEXER_PORT||8791)+'/health').then(r=>process.exit(r.status===200?0:1)).catch(()=>process.exit(1))"]

# -g: tini signals the whole process group (tsx and the node it spawns)
ENTRYPOINT ["/usr/bin/tini", "-g", "--", "/app/deploy/lean/entry.sh"]
