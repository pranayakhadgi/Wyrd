# ADR-0004: Postgres over SQLite

**Date:** 2026-08-19
**Status:** Accepted

---

## Context

<!-- TODO: discuss why a networked RDBMS was chosen over an embedded one —
     concurrency model, WAL limits in SQLite under parallel writes from workers,
     need for LISTEN/NOTIFY or row-level locking, deployment target. -->

## Decision

<!-- TODO: state the chosen version, driver, and migration tool. -->

## Consequences

<!-- TODO: trade-offs — requires Docker in dev, slightly heavier local setup,
     but gains concurrent writer support, richer query planner, extensions. -->
