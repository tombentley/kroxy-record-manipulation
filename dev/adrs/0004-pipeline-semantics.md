# 0004. Pipeline semantics: ordered steps, every step runs, first absorber wins

Status: Superseded in part by 0020
Date: 2026-12-17 (decided 2026-12-10; attribution refined 2026-12-16)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §3.2, §4, P2, P7, P15 (deleted; see git
history); `f9254b1`, `0716516`

## Context

The investigation code used undocumented first-match-wins selection and had a window that was not a
real bound on in-flight work. Decorators (absorbing a failure, substituting a value) need a uniform
place in the pipeline.

## Decision

- **Ordering.** Steps run in config order. Edits compose via `RecordEdit.andThen`: scalars (key,
  value, timestamp) are last-writer-wins, header patches concatenate in call order, and a later
  `REPLACE_ALL` supersedes all earlier header state.
- **Every step always executes**, even after a `StepFailure`. A default step propagates an incoming
  failure untouched, and any step may absorb one (e.g. `OnError`). The first absorber wins; if none
  absorbs, the terminal `onError` policy applies (ADR 0003).
- **Attribution** (step index + plugin name) travels on `StepFailure`. A step-raised `StepFailure` is
  re-attributed to that step's position; passed-through failures keep theirs.
- **One window slot per record across the whole pipeline**, not per step. `windowSize` (default 50)
  is a hard bound on in-flight transforms: the issue gate applies per record, not just per batch.
- **In-order emission is mandatory.** A slow record holds up its batch and everything after it on
  that connection. This is accepted (Kafka ordering semantics) and bounded by the budget (ADR 0005).
- **Threading.** `configure` runs on the startup thread and `transform` on the assembly executor; a
  returned stage may complete anywhere, and the driver marshals completions back. Plugins are
  thread-safe and never block. Any `CompletionStage` is accepted: the driver never calls
  `toCompletableFuture()`.

## Consequences

- Decorator plugins need no framework support: they are ordinary steps that inspect `pending()`.
- Three open issues question parts of this model and would supersede this ADR if adopted: #25
  (compositional error handling; a partially edited record must not be forwarded by default), #28
  (`StepOutcome` cannot carry an edit alongside a pending failure) and #29 (steps fail open by
  default unless they hand-roll propagation).
