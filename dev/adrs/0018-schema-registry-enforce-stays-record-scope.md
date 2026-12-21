# 0018. `SchemaRegistryEnforce` stays a record-scope plugin; recasting it is gated on benchmarks

Status: Superseded by 0023
Date: 2026-12-17 (decided 2026-12-14 – 2026-12-15)
Origin: `dev/plans/2026-12-schema-registry-enforcer-revised-spi.md` V-D1, V-D4, V-D6;
`dev/plans/2026-12-schema-registry-enforcer.md` T5, T12 (deleted; see git history)

## Context

Reviewers pointed out that the enforcer decodes a payload to validate it and then throws the result
away, so any later payload step parses again. Recasting the enforcer as a payload plugin used to lose
failure categorisation. ADR 0009 fixed that, so the recast became legal.

## Decision

- The enforcer remains a **record-scope** plugin with `recordMembers` (default `[recordValue]`), so a
  single step validates key and value with one shared registry client and cache.
- It is **not** recast as a payload plugin for now, because:
  - a payload plugin needs one `ApplyTo` block and one config copy per member;
  - for validation-only pipelines, a recast is strictly worse (an extra re-encode on the happy path
    with no reuse benefit);
  - the gain (one decode shared across a `Chain` with aligned codecs, ADR 0013) needs measured
    evidence.

  The recast and a benchmark suite are tracked together in #16.
- Enforcement is by schema id only: no subject or topic check (#18).
- Header-framed records fail closed with "not in Confluent wire format", and `headersWithKey(...)`
  targets are rejected at configure time until header-carried ids land (#17).
- The only metric is the filter's errors counter; plugin and cache metrics are #21.

## Consequences

- #16 must produce benchmark numbers before the recast is accepted, and should revisit this ADR
  when it lands.
- The cross-step codec memo (#14) is decided under its own issue, not as a side effect of this
  plugin.
