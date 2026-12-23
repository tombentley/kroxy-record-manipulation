# manipulation-plugins

The built-in plugins: `InjectHeader`, `OnError` (record scope), `Chain` (payload scope) and the three presence
gates `FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull` (payload scope) — small, genuinely useful steps a
Proxy User can configure next to the framework's own, plus the composition mechanisms payload-scope steps need.

## What this module does

Six single-purpose plugins and nothing else:

- **InjectHeader** — stamp a statically configured header on every matched record (for example a compliance marker
  or a routing hint), against the record as it looks at this point in the pipeline.
- **OnError** — absorb a failure reported by an earlier step (permanent or any) by applying a substitution
  edit (`clearKey` / `clearValue` / `clearHeaders`), so the pipeline continues with the member cleared instead of
  failing the record.
- **Chain** — run payload-scope steps in configured order on one record member; aborts on the first failure with
  chain-step attribution (`chain step <k> ('<plugin>')`); short-circuits the remaining steps (without failing
  anything) when a step votes `Result.Clear`; refuses to contain another chain at configuration time.
- **FailOnNull** — presence gate: fail (permanently) the member whose presence case matches its `match` set —
  the absent member by default, zero-byte members opt-in (`match: [null, empty]`); everything else passes
  through reference-identical.
- **RemoveMemberOnNull** — presence gate: complete with `Result.Clear` (the member ends absent; kind-aware at
  the enclosing `ApplyTo` — tombstone for key/value, every occurrence named removed for headers) when the
  member's presence case matches its `match` set; everything else passes through reference-identical.
- **SynthesizeIfNull** — presence gate: synthesize a configured value (`value`, UTF-8 by default; `encoding:
  utf8 | base64 | hex`) for the absent member, as a `Present` member; every other member passes through
  unchanged.

## Public API

**Internal to this project.** Built-ins are *configured, not linked against* — Proxy Users reference them by
implementation name in the proxy configuration, and nothing outside this repository consumes their Java types.
Not covered by the SPI-compatibility policy; may change in any release. Class javadocs carry the full behavioural
contract including configuration blocks (see each class); this README points at them.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-02 | `Chain` runs payload steps in order; a step's `Result.Problems` (like a thrown exception) aborts the sequence with attribution `chain step <k> ('<plugin>')`; a step's `Result.Clear` short-circuits the remaining steps and is returned as the chain's outcome (not an error, not attributed); chain-in-chain is rejected at configuration time; header operations recorded by one link accumulate across the links in call order and fold at the enclosing bridge. | `Chain`; `ChainTest`, `ApplyToTest` |
| FR-PLG-03 | `InjectHeader` sets a static UTF-8 header (`replace: first\|last\|none`, `whenAbsent: noop\|addFirst\|addLast`) against the accumulated record; `OnError` absorbs a failure standing from an earlier step (`on: permanent\|any`) by clearing key, value and/or headers. | `InjectHeader`, `OnError`; `InjectHeaderTest`, `OnErrorTest`, `InjectHeaderFoldTest` |
| UC-2 | Stamp a static header on ingress/egress. | `InjectHeaderIT` (`manipulation-it`) |
| UC-5 | Clear a bad value instead of failing the partition. | `OnErrorTest#permanentFailureAbsorbedByDefault`; `firstAbsorberWins` (`manipulation-filter`) |
| UC-7 | Compose several payload transformations on one member. | `ChainTest` |
| NFR-SAFE-01 | Built-ins inherit fail-closed: an unmatched header configuration never rewrites the record, an absorbed failure is logged and counted like any other. | `OnError`, `InjectHeader`; `RecordManipulationFilterErrorTest` |

Collaborates on: FR-PLG-01 (these plugins are what `ApplyTo.via` typically points at), FR-PIPE-03 (absorb semantics).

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

**Not a boundary:** these plugins trust the Proxy User's configuration and the classpath's plugins entirely; they
are conveniences, not enforcement and not isolation. Nothing else to threaten: these plugins do not interpret
record bytes, so there is no input-handling attack surface beyond the pipeline's own.

## Architecture and decisions

- **One plugin, one job.** Each class is deliberately small; policy (where to apply, what to do on absent member,
  absorb or fail) lives in the pipeline composition, not inside the plugin.
- **The gates are the composition mechanism for presence policy** (option A of the member-presence design): one
  axis (presence), three minimal spellings (fail, clear, synthesize), no configuration grammar. The absent
  member is not special to any of them beyond being a case they may match; `Chain` gains exactly one rule
  for them (`Clear` short-circuits the remaining steps, not an error, not attributed). `match: [null]` is the
  default; `match: [null]` unquoted in YAML binds as the null token (YAML produces a Java null entry, which the
  gates accept as `null`). `Present` never matches a gate.
- **Absorption is explicit.** `OnError` is the *only* built-in that swallows failures, and only failures matching
  its `on` kind; everything else lets failures propagate to the terminal policy.
- **Accumulated-record semantics.** `InjectHeader` and `OnError` both observe the record as accumulated so far — composing
  correctly with earlier stages (for example, an earlier stage that adds the same header).
- **`Chain` is a payload plugin, not a record plugin.** It is one payload step to `ApplyTo`; nesting it from
  another payload step is refused at startup — no chain cycles, no chain growth beyond one level.
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted; vetting,
  signing and distribution are deployment concerns, this module has no opinion. Untrusted inputs (records,
  registry responses) keep their existing bounds. The same statement lives in `manipulation-spi`'s and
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
plugin (`InjectHeader`, `OnError`, `Chain`, `FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`), and
[docs/proxy-user-reference.adoc#steps](../docs/proxy-user-reference.adoc#steps) for the configuration reference and
[docs/proxy-user-reference.adoc#chain](../docs/proxy-user-reference.adoc#chain) for composition. Typical wiring:
`ApplyTo` (record scope) → `Chain` (payload scope) → JSON steps (`manipulation-format-json-jackson2`), with a
presence gate prepended when the pipeline must not see an absent member.

## See also

- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — configuration reference
- [docs/plugin-developer-guide.adoc](../docs/plugin-developer-guide.adoc) — writing your own single-purpose steps
- `manipulation-spi` — the contracts these plugins implement
