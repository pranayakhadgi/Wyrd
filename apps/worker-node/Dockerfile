# syntax=docker/dockerfile:1
# ── @wyrd/worker-node ─────────────────────────────────────────────────────────────
# Verðandi (TypeScript worker). Consumes wyrd.tasks.{node,any}, publishes
# results to the WYRD_RESULTS JetStream stream.
#
# UNTESTED in the authoring sandbox (no Docker daemon). Build context is the
# repo root, because the app depends on the workspace package
# @wyrd/event-schemas:
#   docker build -f apps/worker-node/Dockerfile -t wyrd-worker-node .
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
COPY apps/worker-node apps/worker-node
# Builds @wyrd/event-schemas first (the "..." selects the app and its deps).
RUN pnpm --filter "@wyrd/worker-node..." build

FROM node:22-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /repo
COPY --from=build --chown=node:node /repo /repo
USER node
WORKDIR /repo/apps/worker-node
# No HTTP port, so no HEALTHCHECK: liveness is the process itself, and the
# worker exits non-zero if NATS is unreachable (compose restarts it).
CMD ["node", "dist/index.js"]
