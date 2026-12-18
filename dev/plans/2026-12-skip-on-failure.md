# Plan — Skip-on-failure: exceptional failure channel, per-block absorption (#28, #29, #25)

**Status:** steps 1–5 implemented on `plan-format-modules` (contract `8798c53`; absorption
reporting `f6dfc71`, #6; mechanical renames `d8c2b34`; manipulation-as-block `bb3613b`, #25; ADR 0020).
Design decided in the 2026-12-18 session (see **Decisions**, §8). **Owner sign-off granted 2026-12-18**
(both gates: the step-1 precondition and the step-4 behaviour change). Depends on nothing;
**blocks `dev/plans/2026-12-payload-member-presence.md` step 3** (its `ApplyTo` rewrite lands on the
same contract) and the SPI freeze (#12). Retired when the work lands on `main`. The
implementation-time cross-reference note for the presence plan is still owed to that plan's step 3.

**Why now:** ADR 0004's either/or `StepOutcome` fails open at the step boundary (#29), cannot carry an edit beside a pending failure (#28), and one terminal policy per flat multi-manipulation pipeline leaks other manipulations' redactions (#25). All three are needs-decision issues, decided here. Doing this before the presence plan's `ApplyTo` rewrite keeps that rewrite small.

---

## 1. End-state shape

### 1.1 `manipulation-spi` — the step contract

```java
public sealed interface StepOutcome permits StepEdit { }   // Option 1: sealed stays, one case
public record StepEdit(RecordEdit edit) implements StepOutcome { }
// StepFailure retained exactly as today — a non-throwable, fold-manufactured REPORT,
// never a returnable outcome (Option 1; splitting it into an exception was rejected:
// Exception is catchable by plugins' own catch (Exception) blocks, reopening #29 inside plugins)

public interface RecordTransform {
    /** Invoked only when no failure is pending. Input is always edit-shaped. */
    CompletionStage<StepOutcome> transform(StepInput input);

    /** Invoked only when a failure is pending; transform() is NOT called.
     *  Default: complete exceptionally — the failure stands with its origin attribution unchanged. */
    default CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
        return CompletableFuture.failedStage(failure.cause());
    }
}
```

`StepInput` (renamed from `StageInput`) **loses `pending()` entirely**; `resolved()` becomes total whenever the step is called (throws only on a drop edit — see §1.3); there is no query for the pending failure. A step that doesn't override `recover` cannot see, attribute, or accidentally erase a failure. The failure is reported to the step only as `recover`'s argument — opt-in code, opt-in sight.

`resolved()` on the degrade path (inside `recover`) resolves the accumulated edits — the degrade path sees the partially-built record. On the happy path it is defined as today.

### 1.2 The fold (`RecordFold`) becomes two-channel

```
editAcc = keep(); failure = null
for step k in pipeline:                       // sequencing per §1.4 blocks
    if (failure == null) {
        out = unwrap(step.transform(input(editAcc)))
        exceptional → failure = attribute(k, step, unwrap(e))   // first-origin wins, as today
        normal      → editAcc ⊕= edit
    } else {
        out = step.recover(failure, input(editAcc))            // transform() NOT called
        normal      → editAcc ⊕= edit; failure = null; reporter.absorbed(failure, ByStep(k))
        exceptional → log + meter secondary; failure stands (first-origin); never re-attributed
    }
// end of block / pipeline: failure unabsorbed → block catch (§1.4) or the terminal policy (unchanged)
```

The drop rule is unchanged in effect (drop edits are edits; INTO_CLUSTER drop is still rejected at the fold boundary by converting to an attributed failure), with one addition in §1.3.

### 1.3 Drop short-circuit

A `RecordEdit.drop()` edit also short-circuits the rest of the pipeline — later steps are not invoked, `drop` honoured (OUT_OF_CLUSTER), record excised. Rationale: the record is decided; running steps on it is side effects without effect. This is a **behaviour change** (previously later steps ran and their edits were folded then discarded); release notes, one migration note, ITs updated.

### 1.4 Manipulation-as-block (#25) — how the fold learns boundaries

Each `manipulation` in the matched set is an implicit **block**; the pipeline is a sequence of blocks in configured order. Failure semantics:

- A failure inside a block skips the rest of **that block** only. Every subsequent step in the block gets `recover` called (default: pass-through). An in-block absorber (e.g. a configured `OnError`) recovers as usual and the block continues to its remaining steps.
- At the block's end, an **unabsorbed** failure falls to the block's catch — the manipulation's existing `onError:` policy, now with block scope:
  - `fail` → the partition fails (connection closed), nothing partial emitted — as today.
  - `respond` → KIP-467 per-record rejection — as today.
  - `drop` → excision (fetch only) — as today.
  - `passthrough` → **this block contributes nothing** (its accumulated edits are discarded, exactly the legacy meaning — nothing partial from a failed manipulation reaches the wire) **and the pipeline proceeds to the next block on the raw record** — instead of forcing later manipulations' steps to run-but-contribute-nothing and then discarding *their* edits too, which is the #25 leak: B's redaction was lost because A failed with passthrough. B now runs on the raw record and its edits apply.
- **Attribution keeps pipeline-global `stepIndex`** (consumers: `policyOf`, KIP-467 `batchIndex`, metrics). Block ranges are known to the fold; cross-block contamination is impossible by construction. Each block knows its failing step's own policy: `policyOf` generalises per block.
- **Single-manipulation behaviour is unchanged** — for the common case the block is the whole pipeline, and `passthrough` is today's `passthrough`.

A manipulation-scoped `substitute`/`replace` `onError` remains what it is today (no such policy exists); operators who want a degraded-but-edit-bearing record configure an in-block absorber (`OnError` with a substitute), which is exactly where such things belong.

### 1.5 Renames (one mechanical pass)

`StageInput` → `StepInput` (SPI, `StageInputImpl`, helpers, javadoc, docs, READMEs, spi-compatibility.adoc — ~107 identifiers / 33 files). `TransformInitializationContext` → `RecordInitializationContext` (mirrors `PayloadInitializationContext`; ~56 / 22). No behaviour change. ADRs are not rewritten (append-only); the rename is recorded in the new ADR and release notes.

### 1.6 SPI and docs bookkeeping

`StepOutcome`'s permitted set shrinks to `{StepEdit}` (NFR-COMPAT-03 / `docs/spi-compatibility.adoc` updated). `StepFailure`'s javadoc re-scoped: the fold-manufactured report passed to `recover` and the terminal policy; never returnable. Sealed-switch exhaustiveness for downstream code requires no default arm and stays that way.

### 1.7 Absorption observability (#6 folds in here)

`FailureReporter.absorbed` is re-shaped to report the absorbing step's attribution as well as the terminal-policy absorption, e.g. `absorbed(StepFailure, Absorption)` where `Absorption` is `ByStep(int pipelineIndex, String plugin) | ByPolicy(ErrorPolicy policy)`. Every absorb emits one log statement and one metric with the absorber's configured name (bounded vocabulary; not free-form). #6 closes as part of step 2.

## 2. Module impact

| Module | Change |
|---|---|
| `manipulation-spi` | Contract (§1.1), `package-info.java`, README; `StepOutcome` permitted set; renames (§1.5) |
| `manipulation-filter` | `RecordFold` rewrite (§1.2, §1.3, §1.4); `StageInputImpl`→`StepInputImpl`; manipulation block ranges; `RecordManipulation` plumbing keeps per-block `onError` |
| `manipulation-plugins` | `OnError` becomes a `recover`-override absorber (no `transform` body logic change); `InjectHeader` pass-through arm deleted |
| `manipulation-test-plugins` | Pass-through arms deleted (`LatencyPlugin`, `RecordingPlugin`, `ScriptedFailurePlugin`) |
| `manipulation-schema-registry` | `SchemaRegistryEnforce` pass-through arm deleted |
| `manipulation-it` | Multi-manipulation `passthrough` expectation rewritten (the #25 fix, deliberately); drop-short-circuit tests |
| `docs` | `con-record-scope-contract` rewritten (the six contract divergences + block semantics); operator reference `onError` block wording; plugin guide; `spi-compatibility.adoc`; release-notes (#12) |
| `dev/plans` | This plan; cross-reference added to the presence plan at implementation time (separate PR — plan PRs carry only the plan) |

No new dependencies. Payload scope, `Chain`, `Result.Clear`, gates, and `format-extraction` are untouched.

## 3. Threat model

Fail-closed by construction; nothing here widens input surfaces, and the untrusted inputs (records, registry responses, bytes) are untouched. `passthrough` remains explicit, always logged and metered, single-manipulation behaviour unchanged. New metric label (absorbing plugin name) draws from configured names — bounded by config, not payload. Plugins remain trusted (presence plan §3 policy; unchanged). Limiter: a Proxy User who configures an absorber *inside* a block forwards degraded bytes deliberately — that is the plugin doing its documented job.

## 4. Sequencing (2–5 steps, each green, each small)

1. `feat!(spi,filter,plugins,test-plugins,schema-registry): skip-on-failure contract` — §1.1–1.3. SPI seal (`StepOutcome permits StepEdit`), `recover` default, `RecordFold` two-channel with **flat pipeline** (blocks arrive in step 4), drop short-circuit, `package-info`, spi-compat note. In-tree call sites migrated **in the same step** — sealing `StepOutcome` and deleting `pending()` breaks every pass-through arm (`OnError`, `ApplyTo`, `InjectHeader`, `SchemaRegistryEnforce`, `LatencyPlugin`, `RecordingPlugin`, `ScriptedFailurePlugin`), so their deletion/reshape (`OnError` becomes a `recover`-override absorber) lands with the contract, not after. ITs green except the deliberate drop expectation change, called out in the commit.
2. `feat(filter,plugins): absorption reporting` — `FailureReporter.absorbed` re-shaped to `ByStep | ByPolicy` (§1.7); metric + log per absorption with bounded label vocabulary; #6 closed. Small, isolated from the contract PR.
3. `refactor!(spi,filter): StageInput→StepInput; TransformInitializationContext→RecordInitializationContext` — mechanical, separate PR for reviewability; grep gate proves zero residue.
4. `feat(filter): manipulation-as-block` — §1.4. `RecordFold` block ranges, per-block catch from the matching manipulation's `onError:`, `FailureReporter.ByPolicy`; multi-manipulation ITs (A fails passthrough; B's mask lands on the raw record); docs `onError` rewrite. **Behaviour change — owner sign-off granted 2026-12-18.**
5. `docs: ADR 0020 + guides + release notes` — new ADR (below); guides and `spi-compatibility.adoc` final; presence plan gains its cross-reference note (implementation-time PR, not this one).

## 5. Acceptance criteria (each a test)

- `transform()` is **not invoked** when a failure is pending (test-plugin counter proves it).
- Default `recover` leaves the failure standing with origin attribution intact; a named plugin never sees it.
- `recover` returning normally absorbs: downstream steps run on the substitution; absorber's attribution on the reporter record; metric emitted.
- **An absorber's substitution lands on top of pre-failure accumulated edits** (degrade path sees partially-built record); an absorber that returns an edit structurally cannot resurrect or discard a failure.
- Exception out of `recover` (any `TransformException` or otherwise): standing first-origin failure kept; secondary exception logged; never re-attributed; `recover`'s caller sees no other failure.
- `resolved()` never throws for a `transform()` invocation; cannot be called during a failure (no failure visible).
- A drop edit: zero later steps invoked; INTO_CLUSTER drop → attributed failure (as today); OUT_OF_CLUSTER → excision (as today, minus later steps).
- Multi-manipulation (step 4): A (`onError: passthrough`) fails; the wire record carries B's edits applied to the raw record — regression test for #25; A's own edits are absent.
- `passthrough` in a single manipulation: byte-identical to today's behaviour.
- `StepOutcome` is exhaustive-switchable without a default arm anywhere in-tree (compile assertion via test).
- Renames: no `StageInput`/`TransformInitializationContext` token remains (`grep -ri` gate in CI script or a test).

## 6. Explicitly not doing

- No explicit `Try`/`Catch` composite plugin (manipulation-as-block chosen; revisit only with multi-manipulation evidence).
- No change to payload scope, `Chain`, `Result.Clear`, gate plugins, or `ApplyTo`'s bridge mechanics beyond the contract (its presence-plan rewrite is downstream).
- No retry/backoff (#23); no resealing tricks; no `pendingFailure()` query (recover's argument is the only sight of a failure).
- `onError:` grammar unchanged; `passthrough` keeps its "failed manipulation contributes nothing, raw record" meaning — what changes is downstream blocks no longer inherit that failure.
- No changes in `manipulation-records` (a drop is `RecordEdit`'s existing `drop()`).
- The freezing release itself (ADR 0008 unchanged).

## 7. Explicit risks / honest costs

- The degrade path is **enumerative**: edits on a failed record happen only inside absorbers. "Just mask everything, always" is no longer expressible without placing the mask in (or ahead of) the absorber — release notes + migration must show the pattern.
- Side-effecting steps (metrics, cache fills, registry lookups) stop firing on doomed records unless they override `recover` — correct, but auditable; called out in the plugin guide.
- `passthrough` semantics change for multi-manipulation pipelines is the one user-visible behaviour change; it is the fix (#25), but it is a behaviour change, and the release notes must lead with it.
- `recover` adds a second method to the implementor's interface (Rob's accepted trade-off); the default carries the polarity so no boilerplate exists to get wrong.

## 8. Decisions from the 2026-12-18 session (record; supersede here, not in ADR 0004)

1. **Skip-on-failure** — `transform()` runs only with no failure pending; `recover()` is the opt-in degrade path; default re-throws. (Rob's framework-mediated option from #29.)
2. **Exceptions are the only failure channel** — `transform`/`recover` signal failure by throwing/completing exceptionally; the fold unwraps, classifies, attributes. No failure case in `StepOutcome`.
3. **`StepOutcome permits StepEdit`** (Option 1); exhaustive switches stay total; `StepFailure` remains a value report.
4. **StepFailure stays a non-throwable record** — events travel exceptionally, reports travel as values; plugins' `catch (Exception)` can never swallow a failure.
5. **`StepInput.pending()` deleted**; `resolved()` total on the happy path; on the degrade path resolves accumulated edits.
6. Renames bundled and landed mechanically before the freeze: `StageInput`→`StepInput`; `TransformInitializationContext`→`RecordInitializationContext`.
7. **Drop short-circuits the pipeline** (§1.3).
8. **Manipulation-as-block** for #25 (§1.4); explicit `Try` rejected for now.
9. Attribution stays **pipeline-global**; per-block `policyOf` derives from block ranges.
10. **Exceptions out of `recover` do not displace the standing first-origin failure**; they are logged and metered only.
11. **`FailureReporter` reports the absorber** (absorbing step vs terminal policy); #6 closes in step 2.
12. Sequencing: **before presence step 3**; this plan first (per-PR), then presence plan rebases onto the new contract. ADRs: new ADR supersedes ADR 0004's "every step always executes", "a step returning StepEdit absorbs" and adjusts the terminal-policy table wording; **ADR 0004 is not rewritten** (append-only); release notes entry added to #12's body.
13. Rob triage of this design is a **precondition** of step 1, not of writing this plan. **Owner sign-off granted 2026-12-18**, discharging both gates (step 1 precondition; step 4 behaviour change).

## 9. See also

`dev/adrs/0004-pipeline-semantics.md` (superseded in part), `0003-fail-closed-error-model.md` (terminal policy, adjusted wording in the new ADR), `dev/plans/2026-12-payload-member-presence.md` step 3 (downstream), `dev/plans/2026-12-post-merge-mop-up.md` (#12 release boundary), `docs/spi-compatibility.adoc`.
