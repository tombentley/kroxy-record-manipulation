# 0026. Payload-scope steps may edit the record's headers, via operations accumulated on the payload context and folded at the bridge

Status: Accepted (amends 0012)
Date: 2026-12-23
Origin: `dev/plans/2026-12-payload-header-editing.md` (deleted; see git history); `99b12d6`, `4b5a3c8`

## Context

Payload-scope steps compute derived metadata that a later pipeline stage must see — a signature, an
attestation, an audit stamp — and a step that needs to unwind its own annotation cannot today: the
record context's `headers()` was a snapshot and the wire record is never exposed (ADR 0012), so a
payload-scope step had nowhere to write. Kafka has no canonical guidance on header multiplicity,
ordering or null values, so any editing surface has to pin semantics down rather than inherit them
from convention.

## Decision

- `PayloadContext` gains two default methods: `appendHeader(String key, byte[] value)` — appends at
  the end of the record's header list, in call order; a null value is legal and produces a
  null-valued occurrence; the value is copied at the call site — and `boolean removeLastHeader(String
  key)` — removes the last occurrence by list order, returns true; no occurrence, returns false (a
  no-op, never a failure by itself). `key` is non-null, non-empty, anything else is
  `IllegalArgumentException`. Names are explicit about position so `prependHeader` /
  `addHeaderAtIndex` / `removeFirstHeader` can be added later without ambiguity.
- The managed context accumulates the calls as an ordered list of operations against a working
  copy; `Chain` threads one context through its links, so operations accumulate in call order across
  links with no changes to `Chain` beyond Javadoc.
- The fold happens exactly once, at the enclosing bridge (`ApplyTo`), only on a `Result.Value`
  outcome, composed onto whatever header edit the member emission already produces (a header-target
  emission included). `Result.Problems`, a thrown exception and `Result.Clear` discard the operations
  wholesale — the same all-or-nothing rule the member's bytes follow. Zero operations means the
  happy-path emission is reference-identical to today's.
- `headers()` stays the as-of-this-step snapshot; read-your-writes is deliberately not provided. The
  op methods are the order-aware surface; `headers()` is the stable one. The asymmetry is documented,
  not smoothed over.
- Out-of-band (`simple()`, and any third-party context that does not accumulate) both methods throw
  `UnsupportedOperationException`; silently dropping a member's header operations is never
  acceptable. `removeLastHeader` returning false is not a failure anywhere.
- Emissions are folded, not the record: the wire record is still never exposed, and the fold remains
  the only place operations become visible. Header operations are per record per bridge invocation —
  for a header target the stage is invoked once per occurrence against the one shared context, so an
  unconditional `appendHeader` stamps once per occurrence (documented).
- No other header operations in v1; they are additive follow-ups on the same op-list machinery,
  demand-gated.

This amends ADR 0012: the payload-scope record context is no longer strictly read-only — it carries
an ordered op accumulator folded into the member edit at the bridge. The rest of 0012 stands: the
wire record is never exposed, `headers()` is still a snapshot, and edits from steps before this one
are the only ones a step sees.

## Consequences

- Stacked instances compose LIFO: two passes of a stamping step over one record pair up
  append-on-the-way-in with remove-on-the-way-out in reverse order — the innermost stamp is removed
  first. `removeLastHeader` is the coherent unwind for append-produced headers, which is why it
  shipped first.
- A failure in any link discards every link's additions, matching member-byte semantics; changing
  that is a pipeline-semantics decision, not a header decision.
- No new edit type, no new bridge, no change to `RecordEdit`: the operations are expressed with the
  existing `HeaderEdits` ops and compose through the existing `andThen` rules.
- Call order, last-occurrence removal and null-valued occurrences are pinned in Javadoc as the
  contract; the README is the map.
