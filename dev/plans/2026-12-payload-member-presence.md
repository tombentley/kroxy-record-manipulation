# Plan — Payload member presence: sealed payload cases, unified `Result`, gate plugins

**Status:** steps 1–3 implemented (`feat(spi): sealed payload cases…`, 634248a; `feat(plugins): gate plugins (FailOnNull, RemoveMemberOnNull, SynthesizeIfNull)…`, 7136f0f; `refactor(filter)!: ApplyTo presence rewrite`, 95da466); step 4 implemented 2026-12-21 (ADR 0022; AGENTS.md trust wording swept; `#12` addenda drafted in the post-merge mop-up plan §2, copied into #12 at the release session); step 5 done earlier (`122efa5`). Written 2026-12-17 after a design review in session (see **Decisions from review**, §8). It executes against `main` and against the **POC regime**: the SPI is not frozen, no compatibility promises are made, and source/binary breakage of plugins is accepted as the cost of getting the vocabulary right.

**Why now:** `dev/plans/2026-12-format-extraction.md` (implemented on `plan-format-modules`, 2026-12) adds the `spi.payload` result vocabulary (`Result`, `ValidationProblem`, `ParseOptions`) and is the first consumer of the payload SPI. This plan **changed what a payload is before that landed**: `Payload` became sealed (`Null` | `Empty` | `Present`), `PayloadTransform.apply` returns `CompletionStage<Result<Payload>>`, and the record→payload bridge lost its `onAbsentMember` special case in favour of ordinary plugin composition. If the unified model is wanted, this is the last cheap moment — freezing or layering more code on byte-only `Payload` would guarantee it never arrives.

**Sequencing:** this plan landed **after** `2026-12-skip-on-failure.md` (S-1…S-5, 2026-12-18) — step 3 was rebased onto the two-channel contract (ADR 0020) — and **before** `2026-12-format-extraction.md`. That plan's step 1 was re-scoped to what belongs to it (`PayloadParser`, `ValidationProblem`, `ParseOptions`, `SchemaConformanceException`); the `Result` vocabulary was created here. The format-extraction plan gained cross-reference notes in a follow-up change; nothing in it other than step 1 was respecified.

---

## 1. End-state shape

### 1.1 `manipulation-spi` — `spi.payload` becomes presence-aware

```java
public sealed interface Payload permits Payload.Null, Payload.Empty, Payload.Present {
    /** The absent case — e.g. a tombstone, a keyless record, a null-valued header occurrence. Carries no data. */
    final class Null implements Payload { /* singleton Payload.null() */ }

    /** The zero-byte case — a member that exists but carries no bytes. Distinct from Null (tombstone ≠ empty value). */
    final class Empty implements Payload { /* singleton Payload.empty() */ }

    /** The usual case — non-empty content. Rejects a zero-remaining buffer; cases are disjoint by construction. */
    final class Present implements Payload { /* ByteBuffer, read-only, remaining() > 0 */ }
}
```

- **Split of axes, pinned (P1).** Presence (`Null`/`Empty`/`Present`) is the payload's structure. Validity is **not** a payload case — it stays in `Result` (`Value` / `Problems`), exactly where the format-extraction plan put it. `Result<T> permits Result.Value<T>, Result.Problems<T>, Result.Clear` gains the third case here.
- **`Result.Clear`** — "ensure the targeted member is absent": key → tombstone key absent (`RecordEdit.clearKey()`), value → tombstone (`clearValue()`), header target → remove **every** occurrence with the targeted name, valued and null-valued (`HeaderEdits.removeAll`, which already exists). Never produced by parsers. Non-error: not attributed, no metric label, short-circuits the rest of a `Chain` without failing anything.
- **`Payload.ofBytes(ByteBuffer)` is retained as normalising sugar**: zero-remaining ⇒ `Empty`, otherwise ⇒ `Present` (defensive read-only duplicate). Call sites that don't care about presence keep compiling with unchanged meaning (today: an empty payload is legal and ambiguous; after: it is `Empty`, unambiguous).
- **`PayloadTransform`** becomes `CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context)`. Javadoc rewritten: steps *always* see one of the three cases; there is no "absent members are skipped" sentence anywhere — that is now the member's case, visible to the stage itself. Recommended (not enforced) behaviour: a stage that does not opt in to presence handling passes the case through unchanged (`Null` in ⇒ `Null` out — see §2).
- **`PayloadCodec<T>` contract:** codecs require `Present`/`Empty` input and throw on `Null` (a codec has nothing to chew on). Plugins case-split before touching codecs; `ManipulationPayloadTransforms`-style helper utilities may be added to the SPI to make the common case (`on Present do X, else identity`) a one-liner. Codec signature change itself (if any) is owned here.
- **`PayloadContext`:** unchanged. It is presence-agnostic (topic/partition/subject/headers).
- **Failure mapping unchanged:** an exception, or `Result.Problems`, from any stage fails the member permanently (attributed to the stage); any other exception is permanent. `Clear` is the only non-failure non-success outcome and carries no attribution.

### 1.2 The three member kinds converge through one vocabulary

| Member target | `Null` (existing semantics) | `Empty` | `Present` | `Clear` (new outcome) |
|---|---|---|---|---|
| `recordKey` | tombstone/keyless | zero-byte key | key bytes | `clearKey()` |
| `recordValue` | tombstone | zero-byte value | value bytes | `clearValue()` |
| `headersWithKey(<name>)` | null-valued occurrence | zero-byte occurrence | occurrence bytes | remove all occurrences named (valued **and** null-valued) |

`ApplyTo` becomes kind-aware exactly once, at the write-back. Nothing else branches on kind.

### 1.3 `ApplyTo` — the special case disappears

- **`onAbsentMember` is retired** (no deprecation window — POC). No `skip`/`fail`/`clear` enum; no `MemberKind` branching around absence detection; no "absent members are never invoked" short-circuit. Every targeted member (occurrence, for headers) flows through the pipeline in all cases.
- **Write-back rules** (kind-aware, at the end):
  - `Value(Present)` → set member bytes; `Value(Empty)` → set zero-byte member; `Value(Null)` → leave member absent (identity ⇒ `RecordEdit.keep()`).
  - `Clear` → `RecordEdit.clearKey()` / `clearValue()` / `HeaderEdits.removeAll(name)`; an already-absent key/value is a no-op (today's `clear` semantics preserved for key/value).
  - `Problems` → permanent failure, attributed to the nested plugin (same message shape as today's wrapping).
  - Per-occurrence identity (`out == in`) ⇒ occurrence unchanged; a whole step that clears nothing and sets nothing emits `RecordEdit.keep()`, as today.
- **Behavioural default unchanged:** a record whose targeted member is absent and whose pipeline does not opt in to presence passes through **byte- and header-identical** — this *is* today's `skip` default, reached by composition rather than by a bridge short-circuit (see §2). Fail-closed is opt-in (prepend a gate). Tombstones never silently stop transiting a route just because the presence model changed.
- **The `clear` docs-vs-code discrepancy is resolved, not preserved:** `Clear` removes valued and null-valued occurrences. Today's implementation strips only when *no* occurrence carries bytes (docs claimed "all headers with the name are removed"). The unified rule matches the docs.

### 1.4 Gate plugins — the composition mechanism (P3, option A)

New built-in payload-scope plugins in `manipulation-plugins`, alongside `Chain`:

| Plugin | Semantics | Notes |
|---|---|---|
| `FailOnNull` | `Null` → permanent `PermanentTransformException` (legible message naming this gate); `Present`/`Empty` → passthrough | `match: [null]` default; `match: [null, empty]` fails on zero-byte members too |
| `RemoveMemberOnNull` | `Null` → `Result.Clear`; otherwise passthrough | The `clear` spelling; `match` as above |
| `SynthesizeIfNull` | `Null` → `Value(Present(configured bytes))`; otherwise passthrough | `value: <string>` (UTF-8) with optional `encoding: utf8 \| base64 \| hex`; the Null→Present case (test data generation, header backfill) |

- **No configuration grammar is added** — no `if`/`match`/`when` constructs anywhere. Composition is plugin ordering plus per-stage case handling. If real-world verbosity pain emerges, sugar (e.g. an `ApplyTo` key prepending a gate) may be added later *without* grammar change — a decision for then, not now.
- **`Chain` needs one rule, not a mechanism:** on `Result.Clear` from a child, it short-circuits the remaining children and returns the `Clear`; it is not an error, so no failure attribution, no abort metric. `Problems` keeps today's first-failure-aborts semantics.
- **Gates are intentionally minimal** — one axis (presence), two outcomes, nothing else. They are also the natural place to hang `match: [null, empty]`; more vocabulary waits for demonstrated need.

### 1.5 Migration semantics (release-notes source)

| Old config | New config |
|---|---|
| `onAbsentMember: skip` | *(nothing — passthrough default)* |
| `onAbsentMember: fail` | `Chain[FailOnNull, <same nested step>]` |
| `onAbsentMember: clear` (headers) | `Chain[RemoveMemberOnNull, <same nested step>]` |
| `onAbsentMember: clear` (key/value) | *(nothing — absent member is already the desired end state)* |
| validation of non-null keys / non-null header values, uniformly | `via: { plugin: SchemaRegistryValidate, … }` in an `ApplyTo` targeting `recordKey` / `headersWithKey(name)` — now one mechanism, presence-aware, for all member kinds |
| pass a tombstone through validation | *(default; unchanged)* |
| synthesize a value for an absent member | `Chain[SynthesizeIfNull, …]` — new capability |

---

## 2. The composition property (why option A, not a conditional)

`Chain` has no early-exit today. Under the passthrough-on-`Null` default, composition still yields exactly the legacy policies:

- **`skip`** — receive `Null`, pass it on; the nested validation stage passes it too; identity propagates back to `ApplyTo` ⇒ record untouched.
- **`fail`** — `FailOnNull` throws ⇒ chain aborts ⇒ permanent failure attributed to the gate ⇒ `ApplyTo` wraps as today.
- **`clear`** — `RemoveMemberOnNull` returns `Clear` ⇒ chain short-circuits ⇒ `ApplyTo` removes/tombstones.
- **synthesis** — `SynthesizeIfNull` emits `Present` ⇒ downstream stages see ordinary bytes.

No config-conditional construct can plausibly be needed for the common cases, which is the design constraint that keeps the config grammar declarative. The `if (member == null) ... else ...` escape hatch is explicitly **not** admitted; if a composition of plugins cannot express a case, that is a signal that a gate is missing, not that the grammar needs branching.

---

## 3. Threat model revision (P5 — owner decision)

Plugins — first-party **and third-party**, anywhere on the classpath — are **trusted**. The Proxy User owns the classpath; that ownership is the accepted top-level risk of the plugin architecture, and per-module threat tables stop re-deriving it.

- **Untrusted inputs remain untrusted.** Attacker-controllable bytes (Kafka records, registry responses, schema text, empty/oversized payloads) still get the existing bounds: item budgets, `StreamReadConstraints`, `MAX_PROBLEMS`, control-char escaping, decode-failure mapping. These mitigate the *input*, not the plugin, and are unaffected by this policy.
- **Rows that collapse** into the root accepted-risk statement (delete, don't tabulate per module): peer-compiler shadowing / rubber-stamping compilers / compilers resolving remote `$ref`s / ignoring `avro.maxDeclaredItems` — all "the Proxy User may load anything, knows it, and accepts it", stated once in the root docs and each module's *Architecture and decisions*.
- **Rows that stay, but reworded:** plugin-defect handling (a throwing step maps to a permanent, step-attributed failure; a misbehaving pipeline can block its own records) remains *engineering behaviour with tests*, not a threat-table entry — bugs are not adversaries.
- **Rows that are genuinely new:** presence-aware plugins can now *create, rewrite or delete members* (synthesize from `Null`, `Clear` a present member — tombstone injection is no longer record-scope-only). One sentence in the root accepted-risk statement covers the class; per-module tables gain (at most) one row pointing at it.
- **`AGENTS.md` and the module READMEs updated in the same change** where they name the semi-trusted tier (the skeleton currently names "semi-trusted (plugin jars, the registry client)"). This is a deliberate change to the skeleton's trust wording, made by owner decision, recorded here; it is not drift.
- **Cross-plan note:** `2026-12-format-extraction.md`'s new modules (`manipulation-schema-model`, `manipulation-format-avro-generic`) and its step-6 rewrite of `manipulation-schema-registry` inherit this policy from birth; that plan gains a note when reworked (§5), so no "semi-trusted" text is reintroduced there.

The scope of the docs edit in this plan: `AGENTS.md` trust wording; `manipulation-spi/README.md`, `manipulation-filter/README.md`, `manipulation-plugins/README.md`, `manipulation-records/README.md` threat tables. Other modules' tables are touched where they name the tier (a sweep list is recorded in the Appendix to avoid half-done sweeps).

---

## 4. Sequencing

1. `feat(spi): sealed payload cases (Null/Empty/Present) + Result.Clear + presence-aware PayloadTransform`. `Payload.ofBytes` normalising; codec `Null`-rejection contract; javadoc rewritten; SPI internals and tests; `package-info.java`; threat-model wording per §3 for spi/filter/plugins.
2. `feat(plugins): gate plugins (FailOnNull, RemoveMemberOnNull, SynthesizeIfNull) + Chain Clear short-circuit`. Tests incl. attribution and ordering.
3. `refactor(filter)!: ApplyTo presence rewrite` — `onAbsentMember` and its special-casing deleted; kind-aware write-back; header licence: per-occurrence identity, per-target `Clear`; all existing payload plugins moved to `Result<Payload>`; ITs adapted (tombstone default, fail, clear, synthesize). `manipulation-test-plugins` updated; docs pages (`ref-plugin-apply-to`, complete-examples, member-targets, fail-closed) rewritten in the same change. **Cross-reference (owed by the skip-on-failure plan):** this step executed against the skip-on-failure contract (ADR 0020) — `transform()` runs only while no failure stands, `recover(failure, input)` is the opt-in degrade path, and an in-block unabsorbed failure falls to the enclosing manipulation's `onError:` policy. The `ApplyTo` rewrite assumed that model throughout.
4. `docs(adr): payload member presence supersedes the onAbsentMember enum`. **Done 2026-12-21** — ADR 0022; ADR 0010's Status line amended (superseded in part; the member *grammar* is unchanged — `recordKey`/`recordValue`/`headersWithKey(<name>)` — only the absence policy moved, and 0010's `onAbsentMember` key wording is what the supersession points at); threat-model sweep per §3 finished (`AGENTS.md` reworded to the trusted-plugins policy; the module READMEs, `docs/` pages and demos were already clean); `#12` addenda written into the post-merge mop-up plan §2 (copied into #12 at the release session). No ADR index exists in this repository — the Status-line amendments are the record.
5. Follow-up (not this plan): rework `2026-12-format-extraction.md`. **Done** (`plan-format-modules`, 2026-12-17/18): step 1 re-scoped to the parser vocabulary; threat-model rows updated to the plugin-trust policy; migration notes rewritten to the gate form; acceptance criteria relocated to per-step exit gates.

Each step must be green. Steps 2 and 3 are ordered; step 4 is last.

---

## 5. Acceptance criteria (each a test)

- `Payload.ofBytes` maps zero-remaining ⇒ `Empty`, otherwise ⇒ `Present`; `Null`/`Empty` are singletons; `Present` rejects zero-remaining.
- Plugins that opt out of presence handling receive `Null` and return it; record is unchanged bytewise and headerwise.
- `FailOnNull` (`match: [null]`) fails a null-valued member permanently naming the gate; `match: [null, empty]` additionally fails zero-byte members; present members pass.
- `SynthesizeIfNull` (UTF-8 and base64 encodings) produces a `Present` member; an downstream `SchemaRegistryValidate`-shaped step then validates it (integration via test plugins).
- `RemoveMemberOnNull` on a header target removes **all** occurrences — valued and null-valued — including pre-existing valued occurrences (deliberately unlike the legacy implementation; matches the legacy docs).
- Key/value `Clear` produces a tombstone (`RecordEdit`/`ResolvedRecord` show null member); on an already-absent member it is a no-op.
- A `Clear` mid-chain short-circuits remaining steps; not an error; no failure attribution; `ApplyTo` performs the removal.
- `Problems` from any stage fails the member permanently with the stage named; exceptions unaccounted by the contract are permanent.
- A codec read/write on a `Null` member fails with the documented exception.
- `onAbsentMember` in YAML fails binding (unknown key) — proving the retirement, not just the absence of tests.
- Zero-copy property intact: a chain in which no stage writes returns the original buffer identity; a null member that passes through yields `RecordEdit.keep()`.
- No module README or `AGENTS.md` names a semi-trusted plugin tier (grep-enforceable).

## 6. Release notes (#12) addenda

- **Plugin SPI breaking:** `Payload` is sealed (`Null`/`Empty`/`Present`); `PayloadTransform` now yields `CompletionStage<Result<Payload>>` with `Result.Clear` added; plugin authors must handle the presence cases (passthrough is the norm).
- **`onAbsentMember` is removed.** Absent members (tombstones included) now transit the pipeline by default; to fail them, prepend `FailOnNull` (`Chain[FailOnNull, …]`); to strip a null-valued header target, prepend `RemoveMemberOnNull`; synthesis via `SynthesizeIfNull`. No auto-conversion of old config — the migration table is in the user guide.
- **Behavioural correction:** header `clear` now removes valued occurrences too (matches the long-standing docs; the old code left valued siblings alone).
- **Threat-model policy change:** plugins are classed *trusted*; classpath ownership is the project's top-level accepted risk; untrusted-input handling is unchanged.
- Zero-copy/identity property unchanged.

## 7. Explicitly not doing

- No conditional configuration grammar (`if`/`match`/`when`); `ApplyTo` gains no branching — sugar, if ever wanted, is gate-prepending only.
- No deprecation window for `onAbsentMember`; no `onAbsent`/`onNull` sub-pipeline slot.
- No `Chain` early-exit semantics other than `Clear` short-circuit.
- No `PayloadCodec` convergence onto `Result` (unchanged from the format-extraction plan's recorded non-goal) — codecs keep their mapping rules; the `Null`-in rejection contract is all this plan adds.
- No `format-extraction` rework inside this plan (step 5 is a pointer to a follow-up).
- No new requirement IDs; FR-PLG-01's wording is reworded in place to the presence model.
- No `manipulation-records` changes beyond `clearKey`/`clearValue`/`removeAll` (all already exist and are reused).

## 8. Decisions from review

Outcomes of the 2026-12-17 session review, recorded so they stay attached to the design:

1. **P1 — axes are separate.** Presence (`Null`/`Empty`/`Present`) is payload structure; valid/invalid remains `Result` currency and never enters the sealed hierarchy.
2. **P2 — the 9-cell matrix is ordinary Java.** Plugins `switch`/`instanceof` over a sealed type; no helper-driven framework is required (a small SPI-side helper may exist; it owns nothing).
3. **P3 — composition, not grammar.** Option A (ordering + gates) chosen over the `onNull:` sub-pipeline (B) and config conditionals (C); `onAbsentMember` retired rather than kept as sugar (D).
4. **P4 — this is a POC.** No freeze-window considerations constrain the SPI redesign; breakage is accepted.
5. **P5 — threat model: plugins are trusted.** Classpath ownership is the top-level accepted risk; per-module semi-trusted rows collapse; untrusted-input mitigations are unchanged; `AGENTS.md` skeleton wording changes in the same change.
6. **Clear is a `Result` case**, not a `Payload` case and not bridge-only: `Result<T>` permits `Value | Problems | Clear`; non-error short-circuit; mapped kind-aware by `ApplyTo`.
7. **`Empty` is a case**, distinct from `Null` (tombstone ≠ zero-byte value) and from `Present` (which carries non-empty bytes by construction).
8. **`Payload.ofBytes` normalises** to `Empty`/`Present` — call-site compatibility sugar, not ambiguity re-admission.
9. **Unconfigured default = pass-through** (today's `skip`); fail-closed is explicit (`FailOnNull`). No behavioural cliff for tombstone-bearing (compacted) topics.
10. **`Chain` gains exactly one rule** (`Clear` short-circuit); `Problems` semantics unchanged.
11. **Codecs reject `Null`** — a codec decoding nothing is a plugin-authoring mistake surfaced loudly.
12. **Sequencing: before `2026-12-format-extraction.md`.** That plan's step 1 re-scopes; its new modules inherit the plugin-trust policy from birth.
13. **The legacy header-`clear` docs/code discrepancy is corrected** (Clear removes valued and null-valued occurrences) rather than preserved for compatibility.

## Appendix — threat-model sweep list

Modules/files whose trust wording was swept in step 4 (swept 2026-12-21: `AGENTS.md` reworded; the rest already clean): `AGENTS.md` (skeleton), `manipulation-spi/README.md`, `manipulation-records/README.md`, `manipulation-filter/README.md`, `manipulation-plugins/README.md`, `manipulation-it/README.md` (policy wording), `docs/` pages naming plugin trust (`con-fail-closed`, `ref-startup-validation`, `ref-plugin-*`), and `demo/` by inspection — `demo/schema-registry-enforce` is retired and replaced by `demo/schema-registry-validate/` in the format-extraction plan (step 9); the replacement was born compliant. New modules (from the format-extraction plan) were born compliant. Any residual "semi-trusted" string after the sweep is a bug in that change.
