# 0020. Skip-on-failure: a two-channel pipeline, manipulation-as-block, fail-closed by default

Status: Accepted
Date: 2026-12-18
Origin: `dev/plans/2026-12-skip-on-failure.md` (deleted; see git history; owner sign-off
2026-12-18, both gates);
steps landed as `8798c53` (contract), `f6dfc71` (absorption reporting, #6), `d8c2b34` (renames),
`bb3613b` (manipulation-as-block, #25); release notes for 0.1.0 (#12); issues #6, #25, #28, #29

## Context

ADR 0004 modelled the failure channel as a value: a step's `StepOutcome` was either a `StepEdit`
or a `StepFailure`, an incoming failure travelled as an argument available to every later step
(`StepInput.pending()`), and a default step failed *open* — it had to hand-roll propagation, and
most steps didn't. Three defects surfaced in the #15 review:

- **#29** — a step written the natural way (do the work, forget the failure) failed open: its
  edits were folded beside a standing failure it could not see.
- **#28** — the either/or `StepOutcome` could not express "an edit, and a failure is still
  pending": the fold had to either absorb (masking whatever else the edit carried) or keep the
  failure (discarding the edit).
- **#25** — one terminal policy per flat pipeline leaked edits across manipulations: a failing
  manipulation's `passthrough` discarded every later manipulation's edits, even those that would
  have applied cleanly to the raw record.

ADR 0004's ordering, window, in-order emission and threading decisions stand. This ADR supersedes
its absorption-model decisions ("every step always executes", "a step returning `StepEdit`
absorbs"), adjusts ADR 0003's `passthrough` wording in place here (ADR 0003 is not rewritten),
and records two mechanical pre-release renames. ADR 0004 is not rewritten (append-only); its
Status line points at this ADR.

## Decision

1. **Skip-on-failure.** `RecordTransform.transform(StepInput)` is invoked only while no failure is
   standing. While one is standing, `recover(StepFailure, StepInput)` is invoked instead — opt-in
   code, opt-in sight. The default `recover` completes exceptionally with the failure's cause, so
   the first-origin failure stands with its attribution unchanged.
2. **Exceptions are the only failure channel.** A step signals failure by throwing or by completing
   its stage exceptionally; the fold unwraps, classifies (a `TransformException` case, otherwise
   permanent) and attributes (step index + plugin name, pipeline-global, first-origin wins).
   `StepOutcome` is sealed over exactly `StepEdit`. `StepFailure` is a non-throwable value report:
   events travel exceptionally, reports travel as values, and a plugin's `catch (Exception)` can
   never swallow a failure.
3. **No query for a pending failure.** `StepInput.pending()` is deleted; there is no way for a
   `transform()` invocation to see a failure. `resolved()` is total whenever the step is called
   (it throws only on a drop edit); on the degrade path it resolves the edits accumulated before
   the failure — an absorber sees the partially-built record.
4. **An absorber's edit lands on top of pre-failure accumulated edits.** `recover` completing
   normally absorbs the standing failure; the first absorber in pipeline order wins. An absorber
   cannot resurrect or discard a failure it does not absorb: completing normally *is* absorbing,
   and there is no other way to make the failure stop standing.
5. **Manipulation-as-block.** Each matching manipulation is an implicit block; the pipeline is the
   configured sequence of blocks; pipeline indices stay global, so attribution, KIP-467
   `batchIndex` and the metrics are unaffected. A failure skips the remainder of its block only.
   At the block's end, an unabsorbed failure falls to that manipulation's `onError:` policy
   (ADR 0003) with block scope:
   - `fail` / `respond` — the partition fails; no later block runs (nothing partial is emitted).
   - `drop` — the record is excised (fetch only), as before.
   - `passthrough` — the failed block contributes nothing: its edits are discarded (the record
     falls back to its state at the block's start) and the pipeline proceeds to the next block on
     the raw record. This narrows ADR 0003's `passthrough` rows ("raw record forwarded") — the
     failed manipulation still contributes nothing — to the block that raised the failure, instead
     of every later manipulation. Other manipulations' redactions are no longer collateral
     damage. Single-manipulation pipelines are unchanged.
6. **Drop short-circuits the pipeline.** A `RecordEdit.drop()` edit ends the pipeline: later steps
   are not invoked; `drop` is honoured (fetch, OUT_OF_CLUSTER) or rejected at the fold boundary
   (produce, INTO_CLUSTER → attributed failure) exactly as before.
7. **Exceptions out of `recover` never displace the standing failure.** They are logged and
   metered; the standing first-origin failure keeps its attribution; `recover`'s caller survives
   to the block's catch or the next block carrying the standing failure alone.
8. **Every absorption is observed.** `FailureReporter.absorbed(StepFailure, Absorption)` where
   `Absorption` is `ByStep(pipelineIndex, plugin)` (a step whose `recover` completed normally) or
   `ByPolicy(ErrorPolicy)` (a block's `onError` policy). One WARN log and one
   `manipulation.absorbed{...,absorber=...}` counter increment per absorb, tagged with the
   absorber's configured name — a plugin name or a policy wire name, bounded by configuration,
   never by record content. `manipulation.errors{policy,...}` still counts terminal-policy
   absorptions only. (#6)
9. **Renames, mechanical, pre-freeze.** `StageInput` → `StepInput`; `TransformInitializationContext`
   → `RecordInitializationContext`. ADRs and plans keep the old names (append-only history); the
   `etc/check-renamed-tokens.sh` CI gate fails if a retired token reappears elsewhere.

## Consequences

- Fail-closed by default is now structural, not remembered: a step that does nothing about a
  failure cannot contribute to a record that carries one. #29 is closed by construction; #28 by
  deletion (there is no either/or left to carry two things); #25 is closed by block scope.
- The degrade path is enumerative: edits on a failed record happen only inside `recover`.
  "Just mask everything, always" is no longer expressible unless the mask is placed in (or ahead
  of) the absorber; the release notes and the migration note show the pattern.
- Side-effecting steps (metrics, cache fills, registry lookups) do not fire on doomed records
  inside the failing block. Correct by design, and auditable via `manipulation.absorbed`.
- ADR 0004's "decorator plugins need no framework support" is retired: the framework mediates
  (`recover` is the uniform, opt-in place), which is what makes the fail-closed default possible.
- Attribution stays pipeline-global; block ranges are known to the fold, so cross-block
  contamination is impossible by construction. `onError:` grammar is unchanged; `passthrough`
  keeps its "failed manipulation contributes nothing, raw record" meaning — what changes is only
  that downstream blocks no longer inherit the failure.
- `manipulation.absorbed` may count a record once per failed manipulation (a failed block is one
  `ByPolicy` report) — the metric's javadoc and the operator reference say so.
- `Chain`, payload scope, the gates and `manipulation-records` are untouched. The payload-member
  presence plan's `ApplyTo` rewrite lands on this contract.
- Pre-freeze, so plugins rebuild once; all of the above is in the 0.1.0 release notes, which lead
  with the multi-manipulation `passthrough` behaviour change.
