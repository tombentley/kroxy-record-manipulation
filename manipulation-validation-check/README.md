# manipulation-validation-check

The check engine for business-domain validation: the neutral value model, the check SPI, the CEL backend and
the problem assembly. One engine for every format; the format plugins depend on this module.

## What this module does

Provides the machinery a domain-validation plugin runs: the `CheckValue` model a format binding converts a
matched position into (lossless-or-fails, lazily per matched position), the `CheckContext`/`CheckOutcome`
pair and the `Check` SPI a check engine implements, the CEL backend (`CelCheck`), the per-artifact compilation
of one entry (`CompiledValidation`), the per-member problem assembly (`ProblemCollector`) and the bound entry
itself (`ValidationEntry`). Selection (walking the tree, producing the `Match`es) is the path bindings' job;
walking and throwing is the plugins' job; this module owns everything in between — and never imports a format.

## Public API

**Internal.** Not covered by the SPI-compatibility policy; unfrozen; may change in any release with the plans
that consume it. Nothing outside this repository should link against it. The public surface: `CheckValue`,
`CheckContext`, `CheckOutcome`, `Check`, `ValidationEntry`, `ValidationSubCheck`, `CheckKind`,
`CompiledValidation`, `CelCheck`, `CheckValues`, `PositionSignature`, `ProblemCollector`,
`CheckCompileException`, `ZeroCandidatePositionsException`. Javadoc is the contract — read the package
documentation first; it states the compilation and failure semantics in one place. No Proxy User-facing
identifier of its own: it is consumed by the domain-validation plugins (`AvroDomainValidate`,
`ProtobufDomainValidate`, `JsonDomainValidate`).

## Requirements

This module owns **no requirement IDs**. It is the engine the domain-validation plans are specified against:
`dev/plans/2026-12-domain-validation.md` and its Avro/Protobuf/JSON companions cite it for the model, the
multiplicity rule (`minMatches`/`maxMatches`), the message policy, the compilation flow and the nested
`checks:` grammar (ADR 0026). The failure type it co-produces with, `ValidationException`, is owned by
`manipulation-core`. Do not mint IDs for engine behaviour here.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (first- and third-party,
anywhere on it — the Proxy User owns the classpath; that is the project's accepted top-level risk). A plugin is
free to call this library however it likes, to the same extent it is free to do anything else in-process.

**Untrusted:** Kafka clients, the schema registry, and record bytes — attacker-controllable input the converted
values flow from.

There is no sandboxing of plugins and no trust boundary between this module and its caller. Record-derived
values flow only into a closed, terminating expression engine: no I/O, no network, no filesystem, no reflection,
no mutation of the record, RE2-backed regex (no ReDoS), structurally terminating comprehensions, a 4 KiB UTF-8
cap on expression source per sub-check, and problems capped at `ParseOptions.MAX_PROBLEMS`. A hostile producer
can at worst fail the record permanently (fail closed — the point) or burn CPU proportional to the tree
against the parse budget; it cannot read files, smuggle content into logs, or influence a failure message.
Compilation happens at artifact-build time with CEL's type checker; compiled programs are cached with the
artifact, so a hostile *producer* never reaches a compiler. A hostile *configuration* (the Proxy User's own
file) is the Proxy User's call to make.

| Threat | Mitigation |
|---|---|
| Record bytes as expressions | Impossible by construction — checks are configuration, compiled at artifact-build; record bytes never enter the compiler |
| Payload content in failure messages / logs / `recordErrors` | The failure message is the failing sub-check's static configured message, verbatim — the engine cannot contribute to it (policy A); `ValidationProblem` bounds and escapes locator and message; the CEL exception message (which can embed operand text) is never propagated |
| ReDoS in `matches(...)` | RE2-backed regex via cel-java; a JDK-regex-only construct fails evaluation, which is a permanent failure — never a hang |
| Expression loops / unbounded evaluation | Structural termination: no recursion, comprehensions bounded by real collection sizes, 1024 walk depth at the binding; engine has no eval cost budget — residual CPU is bounded by the tree ceiling of the parse budget (accepted) |
| Config typo'd selector that can never match | Zero candidate positions under the schema is a poisoned artifact: permanent failure naming entry + schema id at first use — `ZeroCandidatePositionsException` (JSON keeps the degraded warning-tier form) |
| Entry that can never fire / silently skipped branch | Exhaustiveness at artifact build (typed formats): a candidate no sub-check admits, or a sub-check no candidate admits, is one configuration failure with every issue reported; overlap between specific sub-checks is a binding-time rejection; JSON keeps a best-effort runtime filter (uncovered node classes skip silently — accepted, no schema to be exhaustive against) |
| Startup-time blinds pulled into the record path | Checks compile at artifact-build only; compilation failure is a configuration failure naming the issues; the per-record path is conversion + evaluation only |
| CEL engine exception mid-record | Never thrown: a `Fail` with a static, allocation-free detail; attribution unchanged |

## Architecture and decisions

- **Model, then engine, then assembly — no format types anywhere.** `CheckValue` is the neutral sealed model
  (exact `Decimal`/`Uint` where CEL can't hold them); bindings convert lazily per *matched* position; this
  module never walks and never imports a format.
- **The nested grammar (ADR 0026).** An entry carries `checks:` — a non-empty list of `{kind, check,
  message}` sub-checks sharing the path, the code and the multiplicity. `kind` is the closed CEL-name
  vocabulary (`bool, int, uint, double, string, bytes, timestamp, null, map, list`, or a list of them,
  normalised to a set) plus the `any` catch-all spelling; `decimal` positions select `double` and `date`
  positions select `timestamp`. Specific sub-checks win; `any` catches the rest. Path selection stays Tier-0
  (ADR 0024 untouched) — discrimination lives in the entry, never in the selector.
- **Disjointness at binding.** Specific (non-`any`) sub-check kind sets are pairwise disjoint per entry —
  an admitted candidate resolves to exactly one sub-check; overlap is an `IllegalArgumentException` at
  binding. At most one `kind: any` sub-check per entry. `kind` outside the closed CEL-name set is rejected
  at binding (`CheckKind.parse`).
- **Exhaustiveness at artifact build (typed formats).** The schema-enumerated candidate position signatures
  for the path must each route to exactly one sub-check; every sub-check must route at least one candidate.
  Both failure classes are reported in one complete pass (`CheckCompileException`); zero candidates poisons
  the artifact. Strict, including schema drift — a branch the entry does not cover poisons at first use.
  The only opt-out is `kind: any`, surfaced as `CompiledValidation.usesAnyCatchAll()` for bindings to log
  a per-artifact-build warning. JSON degrades deliberately: no exhaustiveness; `kind` is a runtime
  node-class filter; a matched node no sub-check admits is skipped silently.
- **Compile at artifact-build, typed per position-type signature.** Tier-0 selectors are schema-enumerable;
  each candidate compiles against the sub-check it routes to (the root `this` shape included); per-record
  cost is zero compilation, ever.
- **No decimal or date in CEL — bind, don't smuggle.** `Decimal` → CEL `double` (exact for `|v| < 2^53`;
  documented approximation; equality predicates on decimals are meaningless in CEL — bounds and formats are
  fine); `Date` → `timestamp` at midnight UTC; `Uint` → CEL `uint` (exact to 2^64−1); `Null` → CEL `null`
  (null positions compile against a `null`-typed variable, so nonsense like `size(value)` is a build-time
  error, not a record-time surprise).
- **Multiplicity is explicit per entry.** `minMatches` is required (no default; `0` = when-present, `1` =
  required); `maxMatches` is optional (`0` asserts absence; omit = unbounded); non-negative, `min ≤ max`,
  rejected at binding otherwise. Cardinality failures are `ValidationProblem`s with locator `""` (the document
  as a whole — the RFC 6901 locator contract is never bent) and the **first** sub-check's static message.
  Multiplicity counts all positions across all branches. Minimum and maximum cannot co-fire; at most one
  cardinality problem per entry; cardinality failures are emitted first, then check failures, each in
  configuration order, capped at 10.
- **`this` is the whole document.** Cross-field invariants (`this['end'] >= this['start']`) need no grammar
  change; one sub-check = one position-kind = one message.
- **Problems are data; the exception is elsewhere.** This module produces `ValidationProblem`s; the plugin
  throws `ValidationException` (core.error) when problems exist — never `SchemaConformanceException`. The two
  are distinct failure classes by ruling.
- **No path-library leak beyond the one type, and no format leak.** The entry holds the compiled
  `PathProgram` (the one `core.path` type this module needs); locators are plain strings end-to-end, as in the SPI.

## Using it

Javadoc is the contract — the package documentation (`validation.check`) states the compilation flow, the
failure semantics and the copy rules in one breath. Format plugins: build one `ValidationEntry` per configured
entry at configuration time (selector compiled there, fail-fast); at artifact-build time call
`CompiledValidation.typed` (or `untyped` for JSON) and let the plugin report the exceptions as configuration
failures naming the entry index — log the `kind: any` warning from `CompiledValidation.usesAnyCatchAll()`;
per member, walk matches, `route`/`evaluate`, collect into a `ProblemCollector`, and throw
`ValidationException` from the plugin when problems exist. Do not restate the Javadoc here; this section
exists so you know where to read.

## See also

- the format path bindings (not yet landed) — they own the walk and produce the `Match`es
- `manipulation-core` — `ValidationException`, `ValidationProblem`, `ParseOptions` (the sink bounds)
- `manipulation-core` (`manipulation.core.path`) — the selector grammar and RFC 6901 locators the entry holds
- `dev/plans/2026-12-domain-validation.md` — the owning plan; the Avro/Protobuf/JSON companions carry the
  per-format conversion matrices
- `dev/adrs/0026-domain-validation-kind-discriminated-checks.md` — the nested grammar, exhaustiveness and the
  `any`-as-fallback ruling
- `manipulation-docs/_modules/con-errors-and-failure-semantics.adoc` — the failure-message rule (option A)
