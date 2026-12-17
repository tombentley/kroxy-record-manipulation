# 0001. The filter is an out-of-tree Kroxylicious plugin with a single version pin

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §2, §7 (deleted; see git history)

## Context

The record-manipulation filter grew out of explorative work inside a Kroxylicious fork. It had to
become something a Proxy User can drop onto a stock proxy. The engine needs the record model
(batches, records, generated message classes), which Kroxylicious publishes only in packages it
calls internal.

## Decision

- The filter is a normal Kroxylicious `FilterFactory` plugin, discovered via `ServiceLoader` from an
  external jar. **No changes to `kroxylicious-runtime` or `kroxylicious-api`** are allowed; if one is
  needed it is raised upstream first.
- The project consumes `io.kroxylicious.kafka.common.record.internal.*` and the generated message
  classes knowingly. A single `kroxylicious.version` property pins every Kroxylicious artifact; the
  testing artifacts (`kroxylicious.testing.version`, `kafka-broker.version`) are aligned to it
  explicitly.
- The coupling to internal types is concentrated in `manipulation-records`, so upstream drift has a
  one-module blast radius. Drift is repaired in code, never with reflection or casts around it.
- Flow control relies on the runtime's existing deferred-stage behaviour: while a filter's returned
  future is incomplete the inbound channel's auto-read is paused, with a fixed (~20 s) timeout. This
  is runtime *behaviour*, not API, and every asynchronous Kroxylicious filter already depends on it.
- The filter-dispatch thread is never blocked. This is a documented convention enforced by review,
  not by the runtime.

## Consequences

- Kroxylicious upgrades are deliberate, one-commit bumps (pin + aligned testing artifacts), gated by
  the full `mvn verify` including the integration tests — see `dev/upgrading-kroxylicious.md`.
- The pinned version must match, or be compatible with, the Proxy User's deployment; the README and
  the Proxy User reference say so.
- An upstream rename can surface in a covered module's public signature. When it does, the
  resolution is the breaking-on-purpose path of the SPI compatibility policy (ADR 0008), never
  skipping the gate.
