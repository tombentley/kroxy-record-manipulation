# manipulation-plugins

The built-in plugins: `InjectHeader`, `OnError` (record scope) and `Chain` (payload scope) — small, genuinely
useful steps an operator can configure next to the framework's own, plus the composition mechanism payload-scope
steps need.

## What this module does

Three single-purpose plugins and nothing else:

- **InjectHeader** — stamp a statically configured header on every matched record (for example a compliance marker
  or a routing hint), against the record as it looks at this point in the pipeline.
- **OnError** — absorb a pending failure reported by an earlier step (permanent or any) by applying a substitution
  edit (`clearKey` / `clearValue` / `clearHeaders`), so the pipeline continues with the member cleared instead of
  failing the record.
- **Chain** — run payload-scope steps in configured order on one record member; aborts on the first failure with
  chain-step attribution (`chain step <k> ('<plugin>')`); refuses to contain another chain at configuration time.

## Public API

**Internal to this project.** Built-ins are *configured, not linked against* — operators reference them by
implementation name in the proxy configuration, and nothing outside this repository consumes their Java types.
Not covered by the SPI-compatibility policy; may change in any release. Class javadocs carry the full behavioural
contract including configuration blocks (see each class); this README points at them.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-02 | `Chain` runs payload steps in order, aborts on first failure attributed `chain step <k> ('<plugin>')`, and rejects chain-in-chain at configuration time. | `Chain`; `ChainTest` |
| FR-PLG-03 | `InjectHeader` sets a static UTF-8 header (`replace: first\|last\|none`, `whenAbsent: noop\|addFirst\|addLast`) against the folded record; `OnError` absorbs a pending failure (`on: permanent\|any`) by clearing key, value and/or headers. | `InjectHeader`, `OnError`; `InjectHeaderTest`, `OnErrorTest`, `InjectHeaderFoldTest` |
| UC-2 | Stamp a static header on ingress/egress. | `InjectHeaderIT` (`manipulation-it`) |
| UC-5 | Clear a bad value instead of failing the partition. | `OnErrorTest#permanentFailureAbsorbedByDefault`; `firstAbsorberWins` (`manipulation-filter`) |
| UC-7 | Compose several payload transformations on one member. | `ChainTest` |
| NFR-SAFE-01 | Built-ins inherit fail-closed: an unmatched header configuration never rewrites the record, an absorbed failure is logged and counted like any other. | `OnError`, `InjectHeader`; `RecordManipulationFilterErrorTest` |

*Corrected wordings:* none affecting this module.

Collaborates on: FR-PLG-01 (these plugins are what `ApplyTo.via` typically points at), FR-PIPE-03 (absorb semantics).

## Threat model

**Trusted:** the operator's configuration (keys, values, policies). **Semi-trusted:** nested payload-scope plugins
composed via `Chain` (operator-chosen, in-process). **Untrusted:** the records flowing through.

| Threat | Mitigation |
|---|---|
| Operator expects `Chain` ordering semantics and gets surprises | Order is documented and tested (`ChainTest`); misordering is a configuration error, visible at review — validation-first remains the operator's responsibility |
| A chain member fails mid-chain leaving the member half-edited | Links run on the (possibly tree-carried) payload; a failure aborts the member and earlier *partial tree edits in the failing link are discarded with it*; the record fails per its `onError` policy |
| `OnError.on: any` masks a registry outage as data quality issues | Explicitly opt-in; `on: permanent` (the default) does not absorb temporary failures; absorbed failures are logged and counted per the fold's normal path |
| Chain-in-chain configuration blows the step budget | Rejected at configuration time by a configure-depth guard — a chain resolving itself, directly or transitively, fails startup (`PluginConfigurationException`) |
| Injected header value is attacker-controlled | It never is: the value is a static config string, encoded UTF-8 — Kafka clients cannot influence it |
| Header injection via configured key with illegal chars | Header keys come from config verbatim; Kafka allows arbitrary non-null keys — operator's responsibility to choose legal names |
| Config smuggling through unmodeled keys | Strict bind (the proxy's parser) — unknown keys fail startup |

**Not a boundary:** these plugins trust the operator's configuration entirely; they are conveniences, not enforcement
and not isolation.

## Architecture and decisions

- **One plugin, one job.** Each class is deliberately small; policy (where to apply, what to do on absent member,
  absorb or fail) lives in the pipeline composition, not inside the plugin.
- **Absorption is explicit.** `OnError` is the *only* built-in that swallows failures, and only failures matching
  its `on` kind; everything else lets failures propagate to the terminal policy.
- **Folded-record semantics.** `InjectHeader` and `OnError` both observe the record as folded so far — composing
  correctly with earlier stages (for example, an earlier stage that adds the same header).
- **`Chain` is a payload plugin, not a record plugin.** It is one payload step to `ApplyTo`; nesting it from
  another payload step is refused at startup — no chain cycles, no chain growth beyond one level.
- **Untagged, shared state.** Plugins carry only configuration (immutable records); no per-record mutable state;
  transforms are thread-safe and stateless per invocation.

## Using it

Configure by implementation name in the proxy YAML — see class javadocs for the exact `config` block of each
plugin (`InjectHeader`, `OnError`, `Chain`), and
[docs/operator-reference.adoc#steps](../docs/operator-reference.adoc#steps) for the configuration reference and
[docs/operator-reference.adoc#chain](../docs/operator-reference.adoc#chain) for composition. Typical wiring:
`ApplyTo` (record scope) → `Chain` (payload scope) → JSON steps (`manipulation-format-json-jackson2`).

## Testing

`InjectHeaderTest`, `OnErrorTest`, `ChainTest`, `ServiceRegistrationTest` (ServiceLoader wiring),
`InjectHeaderFoldTest` (interplay with the fold); `InjectHeaderIT` in `manipulation-it` end-to-end. Run
`mvn verify -pl manipulation-plugins`.

## See also

- [docs/operator-reference.adoc](../docs/operator-reference.adoc) — configuration reference
- [docs/plugin-author-guide.adoc](../docs/plugin-author-guide.adoc) — writing your own single-purpose steps
- `manipulation-spi` — the contracts these plugins implement
