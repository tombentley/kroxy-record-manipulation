# 0012. Read-only record context on both scopes; steps never see the wire record

Status: Accepted (amended by 0026)
Date: 2026-12-17 (decided 2026-12-15 – 2026-12-16)
Origin: `dev/plans/2026-12-spi-redesign.md` X1, S5, G1 (deleted; see git history); `c49c4ab`,
`b0089ce`, `ba2adb6`

## Context

Context-dependent work (topic-derived subjects, principal-based rules, header-carried schema ids)
needs to know which topic and partition a record belongs to, who sent it, and the headers so far.
The original `StageInput.original()` handed steps the raw wire record alongside the pipeline's
current view — a composition hole that let step *f* see *x* when it must only ever see *g(x)*.

## Decision

- **Record scope.** `StageInput` has abstract `topic()`, `partition()` and `subject()`, plus the
  wire record's metadata: `offset()`, `timestamp()`, `sequence()` (−1 when absent) and
  `sizeInBytes()`. These can be abstract because only the framework implements `StageInput`.
- **`original()` is removed.** Steps see only the pipeline-so-far view (`resolved()`). An audit-style
  wire-versus-resolved comparison would need an explicit diagnostic listener, not this accessor.
- **Payload scope.** `PayloadContext` has default `topic()`, `partition()` (boxed: partition 0 must
  be distinguishable from absent), `subject()` and `headers()`. They return null or empty out of
  band. Headers are the *accumulated* headers as of this step, built from the resolved record and
  never from the raw wire headers.
- `subject()` is `io.kroxylicious.identity.Subject`, the stable identity model, converted at the seam
  from whatever the proxy returns. It is the one Kroxylicious type in the payload contract.
- Every buffer handed out by a view is an independent, read-only view positioned at 0; position and
  limit belong to the caller.
- Further accessors (e.g. `direction()`) are added only when a committed consumer exists.

## Consequences

- `StageInput`'s surface is the most freeze-sensitive part of the SPI; it freezes with `Subject`
  attached.
- This unblocks route 2 of subject/topic enforcement (#18) and header-carried schema ids (#17).
