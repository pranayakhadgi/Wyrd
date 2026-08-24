# ADR-0001: Event Bus — NATS over Kafka

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

---

## Context

Wyrd requires a durable, at-least-once message bus to carry task dispatch and result events between the orchestrator (Skuld) and the polyglot worker pool (Verðandi). The bus must be operationally trivial in local development (single Docker container, no ZooKeeper/Raft quorum setup) while still providing persistence so in-flight tasks survive orchestrator restarts.

Candidates evaluated:

| Criterion | NATS JetStream | Kafka (+ Redpanda) |
|-----------|---------------|-------------------|
| Local dev complexity | Single binary, `docker run nats -js` | Requires broker + coordination (ZK or KRaft) |
| Throughput (research scale) | Sufficient (millions msg/s on single node) | Higher ceiling, not needed |
| Persistence model | JetStream streams — durable, replay-capable | Topics with configurable retention |
| Built-in KV / object store | Yes (JetStream KV) | No — requires separate tooling |
| Schema registry | None built-in (we use Zod in `event-schemas`) | Confluent Schema Registry (ops burden) |
| Go client maturity | `nats.go` — official, well-maintained | `sarama` / `confluent-kafka-go` — mature |
| TS client maturity | `nats.ws` / `nats.deno` — official | `kafkajs` — mature but heavier |

## Decision

Use **NATS JetStream** as the event bus for all Wyrd inter-component communication. Tasks are dispatched on the `wyrd.tasks` subject; results flow back on `wyrd.results`. Both subjects are bound to a durable JetStream stream (`WYRD`) with `WorkQueuePolicy` retention so each message is consumed exactly once per consumer group.

## Consequences

**Gains:**
- Zero-dependency local dev: `pnpm infra:up` is all that is needed
- Built-in replay for crash recovery — workers can re-subscribe from a sequence ID
- JetStream KV available for future distributed task-state cache (Phase 3)
- Consistent client libraries for both TypeScript (`nats`) and Go (`nats.go`)

**Trade-offs accepted:**
- Smaller ecosystem than Kafka — fewer off-the-shelf connectors
- No built-in schema registry; we own schema evolution via Zod in `packages/event-schemas`
- Clustering NATS for HA is simpler than Kafka but less battle-tested at very large scale (not relevant at research scale)
