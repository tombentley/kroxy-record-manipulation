# Plan — Payload-scope header editing (`appendHeader` / `removeLastHeader` on `PayloadContext`)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the boundary header-rewrite re-points at the split payload cases (`SchemaTagged`/`Tree` with their `Framing` descriptor); header framing itself is unchanged (D13); this plan's SPI-change section should read as the D1 case rename (`Present` → `Bytes`/`SchemaTagged`/`Tree`).


**Status:** proposed 2026-12-21. Standalone capability plan; the motivating plugins land under it, not inside it.

**Goal.** A payload-scope step can **append a header** to, and **remove a header occurrence** from, the
record being processed, as part of the member's atomic edit outcome — through two methods on
`PayloadContext`: `appendHeader(String key, byte[] value)` and `boolean removeLastHeader(String key)`.
Today a Kafka record's headers are read-only for payload-scope steps (`PayloadContext.headers()` hands out a
snapshot); a step that computes derived metadata a later pipeline stage must see (a signature, an attestation,
an audit stamp) has nowhere to put it, and a step that needs to unwind its own annotation cannot do so either.
Kafka has no canonical guidance on header multiplicity, ordering or null values, so this plan pins the
semantics down in Javadoc rather than leaving them to convention.

**Non-goals.**

- No other header operations. `prependHeader`, `addHeaderAtIndex`, `removeFirstHeader`, `removeAllHeaders`,
  `replaceHeader` are plausible, additive follow-ups built on the same op-list machinery; they are deliberately
  not in v1.
- No change to `headers()` semantics: it stays the pre-step snapshot (see Settled decisions).
- No record-scope changes (`HeaderEdits` / `InjectHeader` etc. are unchanged); no change to `Chain`.
- No enforcement of a header-key naming convention, no charset validation beyond null/empty rejection, no
  per-invocation cap on operations (broker record-size limits are the backstop).
- No SPI freeze. The methods land as an ordinary in-flux SPI addition, documented as additive.
- Nothing in this plan should be read as enabling any specific plugin; it enables *any* payload-scope step to
  mutate the header list under atomic, documented semantics.

**Settled decisions (this proposal).**

1. **Method names are explicit about position.** `appendHeader` and `removeLastHeader` — not `addHeader` /
   `removeHeader`. The call-out-point is deliberate: `prependHeader` / `addHeaderAtIndex(…)` can be added
   later without ambiguity or renaming.
2. **`appendHeader(String key, byte[] value)`** — appends at the end of the record's header list, in call
   order; a `null` value is legal and produces a null-valued header (mirroring the wire case a
   `Payload.Null` header occurrence represents). `key` must be non-null and non-empty; anything else is a
   contract violation throwing `IllegalArgumentException`. `value` is copied defensively at the call site.
   Returns nothing.
3. **`removeLastHeader(String key)`** — removes the **last occurrence** (by list order) of `key` and returns
   `true`, or returns `false` if no occurrence exists (a no-op, not a failure). The caller decides what
   `false` means for its own rigor — the bridge does not fail the record on it. `key` non-null, non-empty.
4. **Op list, one working copy, call order.** Inside a managed pipeline the context accumulates an ordered
   list of ops — `AppendLast(key, value)` / `RemoveLast(key)` — applied in call order to a working copy
   initialised from the resolved headers. `removeLastHeader` therefore sees earlier appends from this
   invocation (and from earlier chain links), not just the wire/earlier-step headers: `append("k", v)` then
   `removeLast("k")` cancels out. `Chain` needs no changes — it passes one context through, so links
   accumulate onto one working list and the fold happens exactly once, in the enclosing `ApplyTo`.
5. **Atomicity with the member outcome, decided at the bridge.** The fold happens in `ApplyTo` at emission
   time and only on a `Value` outcome: the member edit and the header ops become one `RecordEdit`. On
   `Problems`, on a thrown exception, or on `Clear`, the ops are discarded and the member outcome is exactly
   what it is today. Failure of one chain link therefore discards every link's additions — all-or-nothing per
   member, matching how the member's bytes already behave. Zero ops called ⇒ the emitted edit is
   byte/header-identical to today (`RecordEdit.keep()` when the member is also unchanged; reference-identity
   preserved on the happy path).
6. **`headers()` stays a stable snapshot** — the headers as of the start of the invocation, unaffected by this
   invocation's ops (read-your-writes is *not* provided; the op methods are the order-aware surface, the read
   surface is the stable one). The asymmetry is documented, not smoothed over. Folded headers are visible to
   subsequent record-scope steps normally (they are part of the resolved view once folded).
7. **Stacked instances compose LIFO.** Two passes of the same kind of step over one record (nested pipeline
   stages) pair up append-on-the-way-in with remove-on-the-way-out in reverse order — the innermost stamp is
   removed first. This is why `removeLastHeader` ships before any first-removal variant: it is the coherent
   unwind for append-produced headers. Documented with a two-`ApplyTo` consume-path example configured in
   reverse of the produce path.
8. **Out-of-band contexts throw.** The default `PayloadContext` implementations of both methods throw
   `UnsupportedOperationException` — `PayloadContext.simple()` and any third-party implementation must fail
   loudly (mapped to a permanent failure by the caller's bridge) rather than silently drop a member's header
   additions. Only the managed-pipeline context accumulates.
9. **Size and null-valued headers** — no size limits imposed at this layer; broker record-size limits are the
   backstop; `outputToInputSizeRatio` in `resourceControl` remains an upfront reservation factor, not a
   precise per-record byte counter (see Open questions).
10. **ADR 0024** (this plan's closing PR) amends ADR 0012: the record context was read-only by both scopes;
    it now holds an ordered *op accumulator* folded into the member edit — the wire record is still never
    exposed, and the fold remains the only place ops become visible.

**Behaviour (worked examples).**

- *Append only.* A signing step targets `recordValue` via `ApplyTo`; it calls `appendHeader("x-signature", s)`.
  On a `Value` outcome `ApplyTo` emits the member edit plus `addLast("x-signature", s)`. A later record-scope
  step sees the header; the input to this step did not.
- *Append + remove balancing.* A step calls `appendHeader("x-trace", t)` then, conditionally,
  `removeLastHeader("x-trace")` — the op list folds to a no-op; headers come out as they went in (member
  bytes still edited as normal).
- *Stacked contexts (LIFO).* Produce path: audit step (outer) stamps `x-audit`, then signing step (inner)
  stamps `x-signature` ⇒ headers `[x-audit, x-signature]`. Consume path configured in reverse: verify+strip
  `x-signature` (removes the last), then audit-check+strip `x-audit` (removes the now-last). Both unwind
  correctly with `removeLastHeader` alone.
- *Across a Chain.* Link A appends `x-a`, link B appends `x-b` ⇒ folded headers are `[x-a, x-b]`, call order.
  If link B fails, link A's addition is discarded with the member.
- *`removeLastHeader` false branch.* A consume-path verification step strips a stamp if present and proceeds
  regardless if absent; it reads the boolean, not an exception. A step that requires the stamp treats `false`
  as its own permanent failure.
- *Discard on failure.* A step appends, then the member fails (thrown, `Problems`, or a later chain link
  fails) ⇒ no edit, no header change; the record proceeds to the failure policy untouched by both member and
  header effects.

**Architecture and decisions.**

- **Where the sink lives.** On the per-invocation context built by `ApplyTo` (`RecordContext`), not on the
  plugin instance and not on `SimplePayloadContext`; per-record, per-member, created and discarded with the
  invocation. The accumulation is an ordered `List` of small op records; values are defensive copies.
- **No new bridge, no new edit type.** `HeaderEdits.builder()` already expresses `addLast`/`removeLast`;
  the fold composes those ops onto whatever header edit the member emission already produces (header-target
  members included), applied to the resolved header list in op order, then into the same `RecordEdit`.
  `ApplyToTest` gains the fold matrix; `ApplyTo`'s header-target path (per-occurrence) folds per occurrence —
  documented, since a header-target member is itself a header occurrence and stamping headers from it is
  legal but subtle.
- **`Chain` untouched.** It threads one context through; semantics fall out of the sink. Its Javadoc gains
  one sentence: header ops accumulate across links and fold (or are discarded) at the enclosing bridge.
- **SPI surface.** Two methods with `default` bodies on `PayloadContext` (additive; binary- and
  source-compatible). `SimplePayloadContext` inherits the throwing defaults. `package-info.java` Javadoc
  states the op-list/fold rules; `ApplyTo` Javadoc documents fold-on-`Value`, discard otherwise, and the
  `headers()` snapshot asymmetry. Javadoc is the contract; the README is the map.
- **Failure mapping.** `IllegalArgumentException` from a bad key, or `UnsupportedOperationException` under an
  out-of-band context, surfacing from inside a step is permanent (as any other exception type is today).
  `removeLastHeader` returning `false` is never a failure by itself.
- **Dependency direction.** Unchanged: `manipulation-spi` (records dep) → `manipulation-filter` (the fold).
  No new module, no new dependencies.
- **Budget note.** Added header bytes inflate the produced record; broker record-size limits are the
  backstop, and `outputToInputSizeRatio` is a cushion, not a precise accountant — see Open questions.

**Task breakdown (one PR each).**

1. **SPI** — `appendHeader` / `removeLastHeader` on `PayloadContext` with throwing defaults; `package-info`
   Javadoc; `SimplePayloadContext` behaviour documented; unit tests: defaults throw, argument validation
   javadoc-matched, signatures binary-compatible (api-compat reference check passes).
2. **Bridge** — the accumulating context (op list, working copy), `ApplyTo` fold on `Value` only, discard on
   `Problems`/exception/`Clear`, composition with the header-target path, `Chain` Javadoc sentence; unit tests:
   fold matrix (append, remove-true, remove-false, add-then-remove cancel, multi-append order, chain
   accumulation, failure/clear discard, header-target fold, identity when no ops, null-valued append), plus
   existing `ApplyToTest` untouched behaviour asserted.
3. **Docs + ADR** — ADR 0024 (amends 0012; an amendment, not a supersession), developer-guide note for
   plugin authors (ordering, LIFO composition, snapshot asymmetry, discard-on-failure, out-of-band throw),
   `manipulation-spi` / `manipulation-filter` READMEs updated, `spi-compatibility.adoc` records the additive
   methods, api-compat gate green; final sweep; delete this plan in the closing PR.

**Acceptance criteria.**

- A step calling `appendHeader` emits a member edit carrying `addLast` with the value bytes verbatim (and a
  null value when null was passed); a later step observes the header.
- `removeLastHeader` removes exactly the last occurrence and reports truthfully; removing from an empty list
  reports `false` and changes nothing.
- Append-then-remove of the same key in one invocation leaves the header list as configured before the member
  edit.
- Two chain links appending produce both headers in call order; a failure in any link emits no header ops.
- `Value` folds; `Problems`, exception and `Clear` discard — verified by tests, including across a `Chain`.
- Zero op calls ⇒ happy-path emission is reference-identical to today for the member and equivalent to
  `RecordEdit.keep()` for headers.
- `simple()` and a stub third-party context throw `UnsupportedOperationException` from both methods.
- LIFO stacked configuration (two `ApplyTo` blocks, reverse consume-path order) round-trips cleanly in an IT:
  stamps present after produce path, absent after consume path, member bytes round-trip.

**Open questions (deliberately deferred, not silently decided).**

- `prependHeader` / `addHeaderAtIndex` / `removeFirstHeader` / `removeAllHeaders` / `replaceHeader` — additive,
  same op-list machinery; demand-gated.
- Whether folded header bytes should be metered into `resourceControl` accounting directly (vs relying on the
  `outputToInputSizeRatio` cushion) — measurement-led decision, likely its own ADR after this lands.
- Exactly how many ops one invocation may queue — unbounded today; revisit only with evidence.
- Header-key namespace convention (`kroxylicious.io/*` recommended in docs, enforced nowhere) — convention
  review deferred.
- Whether `Chain` should treat "earlier link appended, later link fails" specially (keep-partial vs
  discard-all) — v1 discards all, matching member-byte semantics; changing that is a pipeline-semantics ADR.
