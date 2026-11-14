# syntax=docker/dockerfile:1
# ── @wyrd/orchestrator ─────────────────────────────────────────────────────────────
# Skuld. Runs migrations and provisions JetStream on start (see src/index.ts),
# then serves the API. Readiness = /healthz/db.
#
# UNTESTED in the authoring sandbox (no Docker daemon). Build context is the
# repo root, because the app depends on the workspace package
# @wyrd/event-schemas:
#   docker build -f apps/orchestrator/Dockerfile -t wyrd-orchestrator .
#
# Deliberately boring: one full workspace install, build the app and its
# workspace deps, then copy the built workspace into a slim runtime as the
# non-root "node" user. `pnpm deploy` would give a smaller image; it is an
# optimisation for later, not a demo requirement.

FROM node:22-alpine AS build
WORKDIR /repo
RUN corepack enable && corepack prepare pnpm@11.22.0 --activate
# Manifests first so the dependency layer is cached across source edits.
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .npmrc tsconfig.base.json ./
COPY packages/event-schemas/package.json packages/event-schemas/
COPY apps/orchestrator/package.json apps/orchestrator/
COPY apps/worker-node/package.json apps/worker-node/
COPY apps/wyrd-zero/package.json apps/wyrd-zero/
RUN pnpm install --frozen-lockfile
COPY packages/event-schemas packages/event-schemas
COPY apps/orchestrator apps/orchestrator
# Builds @wyrd/event-schemas first (the "..." selects the app and its deps).
RUN pnpm --filter "@wyrd/orchestrator..." build

FROM node:22-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /repo
COPY --from=build --chown=node:node /repo /repo
USER node
WORKDIR /repo/apps/orchestrator
ENV ORCHESTRATOR_PORT=3000
EXPOSE 3000
HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=10 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.ORCHESTRATOR_PORT||3000)+'/healthz/db').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
CMD ["node", "dist/index.js"]
