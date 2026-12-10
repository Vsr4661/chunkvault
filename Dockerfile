# Single-container cluster: metadata server + storage nodes as separate processes.
# Good for one-click hosts (Render, Railway, Fly.io). For one container per
# machine, see docker-compose.yml.
FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=4000 DATA_ROOT=/data NODES=4 ZONES=2
# No runtime dependencies: Node runs the TypeScript sources directly.
COPY package.json ./
COPY src ./src
COPY public ./public
RUN mkdir -p /data && chown node:node /data
USER node
VOLUME ["/data"]
EXPOSE 4000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s \
  CMD wget -qO- "http://127.0.0.1:${PORT}/healthz" >/dev/null || exit 1
CMD ["node", "src/cluster.ts"]
