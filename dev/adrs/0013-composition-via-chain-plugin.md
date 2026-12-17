# 0013. Payload steps compose through the `Chain` plugin, not through `ApplyTo` grammar

Status: Accepted
Date: 2026-12-17 (decided 2026-12-15)
Origin: `dev/plans/2026-12-spi-redesign.md` C1, S6 (deleted; see git history); `afd6a06`

## Context

Applying several payload steps to one member (validate, then mask, then re-sign) through separate
`ApplyTo` blocks throws the parsed tree away between steps. Zero-marshalling (ADR 0011) only pays off
inside one payload lifecycle.

## Decision

- `Chain` is a composite payload plugin in `manipulation-plugins`, configured
  `steps: [ { plugin, config } ]` with the same strict binding as `ApplyTo.via`. It is the mechanism
  for composing payload steps on one member.
- Links run sequentially, in configured order. The first failure aborts the chain and partial edits
  are discarded.
- Failures keep their category (ADR 0009), with attribution `chain step k ('<plugin>')`. A link that
  returns null fails permanently.
- Children are resolved and configured at startup only. **Chains cannot nest**, directly or
  transitively, and a configure-time guard fails startup if they do. Children close in reverse
  creation order.

Rejected: making `ApplyTo.via` a list, which would reopen the settled config grammar (ADR 0002,
ADR 0010) for one value; the composite is additive and testable on its own.

## Consequences

- Real reuse needs codec alignment between links. A link that reads with an incompatible codec still
  works, just slower.
- Handing a tree-carried payload down the chain costs one encode at the I/O edge, even when nothing
  changed. Chains are opt-in, so pipelines with a single payload step don't pay it.
- Proxy Users can mis-order a chain (validation not first). The Proxy User reference carries ordering
  guidance.
