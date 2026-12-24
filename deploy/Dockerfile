FROM node:24.22.3-bookworm-slim@sha256:873f586f3794f52281bd039bf02c048a0be08fde619338f9941bad1eb6b34530

WORKDIR /app
COPY package.json package-lock.json ./
# Optional build-only trust bundle for networks with a TLS proxy.
RUN --mount=type=secret,id=npm_ca \
    if [ -f /run/secrets/npm_ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/npm_ca; fi; \
    npm ci --ignore-scripts --omit=dev --no-audit --no-fund \
    && npm cache clean --force \
    && install -d -o 1000 -g 1000 -m 0700 /data

COPY src/ ./src/
COPY proto/ ./proto/
RUN chmod -R a+rX src proto package*.json
ENV NODE_ENV=production
USER 1000:1000
CMD ["node", "src/server.mjs", "/data/forge.db"]
