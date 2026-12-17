# 0019. Integration tests run in-VM, need no containers, and are part of `mvn verify`

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` P13, §6 (deleted; see git history);
`6c2022c`

## Context

The filter's behaviour only means something against a real proxy and a real broker. Container-based
test rigs are slow, flaky in CI and unavailable in some development sandboxes.

## Decision

- `manipulation-it` runs a real in-process Kroxylicious proxy (`kroxylicious-integration-test-support`)
  against an in-VM KRaft cluster (`io.kroxylicious.testing:testing-junit5-extension`). There is no
  Docker or Podman anywhere; `kafka_2.13` is declared test-scoped explicitly.
- The ITs run in `mvn verify` through failsafe, with explicit `integration-test`/`verify` executions.
  They are the CI gate, not a separate job, and are tagged `integration` for selection
  (`CONTRIBUTING.md`).
- Sibling modules always resolve from the reactor (`-am`), never from a possibly stale `~/.m2`.
- Fault injection uses the scripted plugins in `manipulation-test-plugins`. There are no wall-clock
  sleeps: tests use latches and bounded waits.
- Wire-level details that Java clients don't expose (KIP-467 `recordErrors`) are pinned by unit
  tests. ITs assert the client-visible surface.

## Consequences

- Anything that genuinely needs containers (the `demo/schema-registry-enforce` run against
  `cp-schema-registry`) is outside CI and must be verified by hand.
- The Kafka client version matrix for the ITs is a release-time decision (#12).
