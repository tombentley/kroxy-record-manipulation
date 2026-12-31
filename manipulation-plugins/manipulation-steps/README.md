# manipulation-steps

The format-agnostic, general-purpose plugins shipped with the filter — composition and flow
(`Chain`, `ApplyTo`, `OnError`, the three presence gates) and utilitarian steps (`InjectHeader`,
`SchemaValidation`) — the steps a Proxy User configures next to the framework's own.

## What this module does

Composition and flow:

- **ApplyTo** — the record-scope-to-payload-scope bridge: apply one nested payload-scope step to
  `recordKey`, `recordValue` or `headersWithKey(<name>)` members of every matched record; the outcome
  is mapped kind-aware at the write-back (`Value` sets bytes, `Clear` ensures the member is absent,
  `Problems` fails permanently).
- **Chain** — run payload-scope steps in configured order on one record member; aborts on the first failure
  with chain-step attribution (`chain step <k> ('<plugin>')`); short-circuits the remaining steps (without
  failing anything) when a step votes `Result.Clear`; refuses to contain another chain at configuration time.
- **OnError** — absorb a failure reported by an earlier step (permanent or any) by applying a substitution
  edit (`clearKey` / `clearValue` / `clearHeaders`), so the pipeline continues with the member cleared instead of
  failing the record.
- **FailOnNull** — presence gate: fail (permanently) the member whose presence case matches its `match` set —
  the absent member by default, zero-byte members opt-in (`match: [null, empty]`); everything else passes
  through reference-identical.
- **RemoveMemberOnNull** — presence gate: complete with `Result.Clear` (the member ends absent; kind-aware at
  the enclosing `ApplyTo` — tombstone for key/value, every occurrence named removed for headers).
- **SynthesizeIfNull** — presence gate: synthesize a configured value (`value`, UTF-8 by default; `encoding:
  utf8 | base64 | hex`) for the absent member, as a `Bytes` member; every other member passes through
  unchanged.

Utilitarian:

- **InjectHeader** — stamp a statically configured header on every matched record (for example a compliance marker
  or a routing hint), against the record as it looks at this point in the pipeline.
- **SchemaValidation** — enforce that a member's carried tree conforms to the schema resolved for it (the entry the
  resolving step attached rides the payload; no registry I/O, no re-parse — the carried artifact check runs per
  member).

Also owned here: **`RecordMemberTarget`** — the shared member-target grammar (`recordKey`, `recordValue`,
`headersWithKey(<name>)`) that `ApplyTo` (and `ApplyToConfig`) bind `recordMember(s)` keys to; the package-info
carries the full grammar. The YAML-bound configuration records live in `plugin.steps.config` — one
`<Plugin>Config` per plugin (`ApplyToConfig`, `ChainConfig`, `InjectHeaderConfig`, `OnErrorConfig`,
`FailOnNullConfig`, `RemoveMemberOnNullConfig`, `SynthesizeIfNullConfig`, `SchemaValidationConfig`) — the
Proxy User-facing configuration contract.

## Public API

**Internal to this project.** Built-ins are *configured, not linked against* — Proxy Users reference them by
implementation name in the proxy configuration, and nothing outside this repository consumes their Java types.
Not covered by the SPI-compatibility policy; may change in any release. Class javadocs carry the full behavioural
contract including configuration blocks (see each class); this README points at them. The
`manipulation-plugin-parent` aggregator enforces the plugin boundary for this module and its siblings: plugins
do not compile against `manipulation.core.internal` and do not depend on `manipulation-filter`.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-01 | `ApplyTo` (record scope) applies one payload-scope `via` step to a `recordMember`; every targeted member transits the pipeline in all presence cases — absent as `Payload.Null`, zero-byte as `Payload.Empty` — and the outcome is mapped kind-aware at the write-back. | `ApplyTo`, `ApplyToConfig`; `ApplyToTest`, `ApplyToFramingTest` |
| FR-PLG-02 | `Chain` runs payload steps in order; a step's `Result.Problems` (like a thrown exception) aborts the sequence with attribution `chain step <k> ('<plugin>')`; a step's `Result.Clear` short-circuits the remaining steps and is returned as the chain's outcome (not an error, not attributed); chain-in-chain is rejected at configuration time. | `Chain`, `ChainConfig`; `ChainTest` |
| FR-PLG-03 | `InjectHeader` sets a static UTF-8 header (`replace: first\|last\|none`, `whenAbsent: noop\|addFirst\|addLast`) against the accumulated record; `OnError` absorbs a failure standing from an earlier step (`on: permanent\|any`) by clearing key, value and/or headers. | `InjectHeader`, `InjectHeaderConfig`, `OnError`, `OnErrorConfig`; `InjectHeaderTest`, `OnErrorTest`, `InjectHeaderFoldTest` |
| FR-SR-01 | A member targeted by the enclosing `ApplyTo` step must arrive as a `Payload.Tree` produced by a resolving step and a read step, carrying the entry; the carried tree is validated against the entry's artifact (tree-typed conformance); never edits the member. Key and value are checked by separate `ApplyTo` steps.[^sr01] | `SchemaValidation`; `SchemaValidationTest`; `SchemaValidationIT` (`manipulation-it`) |
| FR-SR-02 | Absent members transit unchanged by default (pass-through, reached by composition); failing them is opt-in by composing a `FailOnNull` gate in the pipeline; zero-byte members fail with `SchemaConformanceException`. | `SchemaValidationTest` (`nullMemberIsReturnedReferenceIdentical`, `emptyMemberFailsWithSchemaConformanceException`); `SchemaValidationIT` |
| FR-SR-03 (as built on this step)[^sr01] | Non-conformance, a missing/foreign carried schema and a fetch-time flavor failure are permanent (`SchemaConformanceException` / `PermanentTransformException` / `RegistryContentException`); the step performs no registry I/O, so no temporary case exists on it. Temporary (transport) failures exist only on the resolving step and its client. | `SchemaValidation` javadoc; `SchemaValidationTest` failure-arms |
| FR-PLG-05-adjacent | Tombstone (absent member) handling is per member; a record whose **value** is a tombstone can still fail on its **key**. | `SchemaValidation` javadoc; `SchemaValidationIT` (`keyAndValueAreValidatedIndependentlyThroughSeparateApplyToSteps`) |
| FR-CFG-05 | Unknown keywords, empty `recordMembers`, blank/paren-laden header names and unknown keys fail at configuration time. | `RecordMemberTarget`; binding tests (`manipulation-filter`) |
| UC-2 | Stamp a static header on ingress/egress. | `InjectHeaderIT` (`manipulation-it`) |
| UC-3 | Registry-framed, schema-conformant validation; end-to-end evidence lives in `manipulation-it`. | `SchemaValidationIT` (`manipulation-it`) |
| UC-5 | Clear a bad value instead of failing the partition. | `OnErrorTest#permanentFailureAbsorbedByDefault`; `firstAbsorberWins` (`manipulation-filter`) |
| UC-7 | Compose several payload transformations on one member. | `ChainTest` |
| NFR-SAFE-01 | Built-ins inherit fail-closed: an unmatched header configuration never rewrites the record, an absorbed failure is logged and counted like any other. | `OnError`, `InjectHeader`; `RecordManipulationFilterErrorTest` (`manipulation-filter`) |

Collaborates on: FR-PIPE-03 (absorb semantics), FR-RES-01 (the `withBudget` gate in the filter charges for the work these plugins do). `FR-PLG-01` is owned here (see above); `manipulation-filter` hosts the steps and cites it as a collaborator.

The presence gates (`FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`) carry no requirement IDs — none are
minted for them; they are the composition mechanism for member-presence policy (fail-closed is opt-in,
`Chain[FailOnNull, …]`) and are exercised by `FailOnNullTest`, `RemoveMemberOnNullTest`, `SynthesizeIfNullTest`
and `GateCompositionTest`. The unconfigured default is pass-through: an absent member transits the pipeline and
the record is unchanged.

## Threat model

**Trusted:** the Proxy User's configuration (keys, values, policies) and nested payload-scope plugins — first- and
third-party, anywhere on the classpath (the Proxy User owns the classpath; that ownership is the project's accepted
top-level risk, see Architecture and decisions). **Untrusted:** the records flowing through.

| Threat | Mitigation |
|---|---|
| A presence-aware nested plugin creates, rewrites or deletes a member (synthesize from `Null`, `Result.Clear` a present member) | By design — presence handling is the composition's job; classpath ownership is the accepted risk (see Architecture and decisions) |
| A member is validated against the wrong schema | The carried entry is authoritative and coherence-checked (identity ↔ entry ↔ raw type); an incoherent or foreign entry fails permanently naming the case |
| Payload content leaks into logs/`recordErrors`/exception messages | Static messages only — the configured sub-check `message`, verbatim; locator bounded and escaped; never payload bytes |

**Not a boundary:** these plugins trust the Proxy User's configuration and the classpath's plugins entirely; they
are conveniences, not enforcement and not isolation. Nothing else to threaten: these plugins do not interpret
record payload bytes (except `SchemaValidation`, whose threat model lives in its class javadoc), so there is no
input-handling attack surface beyond the pipeline's own.

## Architecture and decisions

- **One plugin, one job.** Each class is deliberately small; policy (where to apply, what to do on absent member,
  absorb or fail) lives in the pipeline composition, not inside the plugin.
- **The gates are the composition mechanism for presence policy** (option A of the member-presence design): one
  axis (presence), three minimal spellings (fail, clear, synthesize), no configuration grammar. The absent
  member is not special to any of them beyond being a case they may match; `Chain` gains exactly one rule
  for them (`Clear` short-circuits the remaining steps, not an error, not attributed). `match: [null]` is the
  default; `match: [null]` unquoted in YAML binds as the null token (YAML produces a Java null entry, which the
  gates accept as `null`). The byte-carrying cases never match a gate.
- **Absorption is explicit.** `OnError` is the *only* built-in that swallows failures, and only failures matching
  its `on` kind; everything else lets failures propagate to the terminal policy.
- **Accumulated-record semantics.** `InjectHeader` and `OnError` both observe the record as accumulated so far — composing
  correctly with earlier stages (for example, an earlier stage that adds the same header).
- **`Chain` is a payload plugin, not a record plugin.** It is one payload step to `ApplyTo`; nesting it from
  another payload step is refused at startup — no chain cycles, no chain growth beyond one level.
- **`ApplyTo` is the one seam between scopes.** Nested failures keep their permanent/temporary category
  (`ApplyTo.viaFailure` preserves the case; anything else is permanent). It lives here, not in the filter, so the
  host stays a pure host (pipeline, config, budget) under the aggregator's plugin boundary.
- **`RecordMemberTarget` is the one member-target grammar** (chosen over a per-plugin spelling): `recordKey`,
  `recordValue`, `headersWithKey(<name>)` — case-insensitive keywords, exact case-sensitive argument, no regex,
  ever. `ApplyToConfig` binds it; third-party plugins can bind it too.
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted; vetting,
  signing and distribution are deployment concerns, this module has no opinion. Untrusted inputs (records,
  registry responses) keep their existing bounds. The same statement lives in `manipulation-core`'s and
  `manipulation-filter`'s architecture notes.
- **Bugs are not adversaries.** A chain member that fails mid-chain aborts the member (attributed
  `chain step <k> ('<plugin>')`) — a throwing step maps to a permanent, step-attributed failure; partial tree
  edits in the failing link are discarded with the abort. That is engineering behaviour with tests
  (`ChainTest`), not a threat mitigation. Misconfiguration (chain cycles, unknown step plugins, unknown keys)
  fails startup, loudly; absorbed failures are logged and counted like any other.
- **Untagged, shared state.** Plugins carry only configuration (immutable records); no per-record mutable state;
  transforms are thread-safe and stateless per invocation.

## Using it

Configure by implementation name in the proxy YAML — see class javadocs for the exact `config` block of each
plugin (`ApplyTo`, `Chain`, `InjectHeader`, `OnError`, `FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`,
`SchemaValidation`), and
[manipulation-docs/proxy-user-reference.adoc#steps](../../manipulation-docs/proxy-user-reference.adoc#steps) for the configuration reference and
[manipulation-docs/proxy-user-reference.adoc#chain](../../manipulation-docs/proxy-user-reference.adoc#chain) for composition. Typical wiring:
`ApplyTo` (record scope) → `Chain` (payload scope) → JSON steps (`manipulation-format-json-jackson2`), with a
presence gate prepended when the pipeline must not see an absent member.

## See also

- [manipulation-docs/proxy-user-reference.adoc](../../manipulation-docs/proxy-user-reference.adoc) — configuration reference
- [manipulation-docs/plugin-developer-guide.adoc](../../manipulation-docs/plugin-developer-guide.adoc) — writing your own single-purpose steps
- `manipulation-core` — the contracts these plugins implement
- `manipulation-plugin-parent` — the plugin boundary (import control, no host dependency) this module builds under

[^sr01]: Corrected wording: the pre-split requirement (recorded in the retired `manipulation-schema-registry`
    README) spoke of the member being "deframed" and the id being "registered". Under the carried-entry pipeline
    the validation step does not look at the wire and never talks to a registry — a member arrives as the tree a
    read step produced, with the resolved entry riding it; the carried entry is authoritative (resolve once at
    the head; zero downstream registry I/O).
