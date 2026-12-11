# syntax=docker/dockerfile:1
# ── worker-go ────────────────────────────────────────────────────────────────
# Verðandi (Go worker). Consumes wyrd.tasks.{go,any}, publishes results to the
# WYRD_RESULTS JetStream stream.
#
# UNTESTED in the authoring sandbox (no Docker daemon, no go.sum).
# REQUIRES a committed go.sum: on a machine with Go and normal network access,
#   cd apps/worker-go && go mod tidy && git add go.sum
# Without it the COPY below fails, loudly and on purpose: building from an
# unpinned dependency set is what the CI comment in ci.yml already warns about.
#   docker build -t wyrd-worker-go apps/worker-go

FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

# distroless "nonroot": no shell, no package manager, runs as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/worker /worker
USER nonroot:nonroot
# No HEALTHCHECK: no HTTP port, and distroless has no shell to run one. The
# worker exits non-zero if NATS is unreachable at start (compose restarts it).
ENTRYPOINT ["/worker"]
