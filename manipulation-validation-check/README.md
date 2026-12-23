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
`CheckContext`, `CheckOutcome`, `Check`, `ValidationEntry`, `CompiledValidation`, `CelCheck`, `CheckValues`,
`PositionSignature`, `ProblemCollector`, `CheckCompileException`, `ZeroCandidatePositionsException`. Javadoc is
the contract — read the package documentation first; it states the compilation and failure semantics in one
place. No Proxy User-facing identifier of its own: it is consumed by the domain-validation plugins
(`AvroDomainValidate`, `ProtobufDomainValidate`, `JsonDomainValidate`).

## Requirements

This module owns **no requirement IDs**. It is the engine the domain-validation plans are specified against:
`dev/plans/2026-12-domain-validation.md` and its Avro/Protobuf/JSON companions cite it for the model, the
multiplicity rule (`minMatches`/`maxMatches`), the message policy and the compilation flow. The failure type
it co-produces with, `ValidationException`, is owned by `manipulation-spi`. Do not mint IDs for engine behaviour
here.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (first- and third-party,
anywhere on it — the Proxy User owns the classpath; that is the project's accepted top-level risk). A plugin is
free to call this library however it likes, to the same extent it is free to do anything else in-process.

**Untrusted:** Kafka clients, the schema registry, and record bytes — attacker-controllable input the converted
values flow from.

There is no sandboxing of plugins and no trust boundary between this module and its caller. Record-derived
values flow only into a closed, terminating expression engine: no I/O, no network, no filesystem, no reflection,
no mutation of the record, RE2-backed regex (no ReDoS), structurally terminating comprehensions, a 4 KiB UTF-8
cap on expression source, and problems capped at `ParseOptions.MAX_PROBLEMS`. A hostile producer can at worst
fail the record permanently (fail closed — the point) or burn CPU proportional to the tree against the parse
budget; it cannot read files, smuggle content into logs, or influence a failure message. Compilation happens at
artifact-build time with CEL's type checker; compiled programs are cached with the artifact, so a hostile
*producer* never reaches a compiler. A hostile *configuration* (the Proxy User's own file) is the Proxy User's
call to make.

| Threat | Mitigation |
|---|---|
| Record bytes as expressions | Impossible by construction — checks are configuration, compiled at artifact-build; record bytes never enter the compiler |
| Payload content in failure messages / logs / `recordErrors` | The failure message is the entry's static configured message, verbatim — the engine cannot contribute to it (policy A); `ValidationProblem` bounds and escapes locator and message; the CEL exception message (which can embed operand text) is never propagated |
| ReDoS in `matches(...)` | RE2-backed regex via cel-java; a JDK-regex-only construct fails evaluation, which is a permanent failure — never a hang |
| Expression loops / unbounded evaluation | Structural termination: no recursion, comprehensions bounded by real collection sizes, 1024 walk depth at the binding; engine has no eval cost budget — residual CPU is bounded by the tree ceiling of the parse budget (accepted) |
| Config typo'd selector that can never match | Zero candidate positions under the schema is a poisoned artifact: permanent failure naming entry + schema id at first use — `ZeroCandidatePositionsException` (JSON keeps the degraded warning-tier form) |
| Startup-time blinds pulled into the record path | Checks compile at artifact-build only; compilation failure is a configuration failure naming the issues; the per-record path is conversion + evaluation only |
| CEL engine exception mid-record | Never thrown: a `Fail` with a static, allocation-free detail; attribution unchanged |

## Architecture and decisions

- **Model, then engine, then assembly — no format types anywhere.** `CheckValue` is the neutral sealed model
  (exact `Decimal`/`Uint` where CEL can't hold them); bindings convert lazily per *matched* position; this
  module never walks and never imports a format.
- **CEL is the only engine in this release.** `dev.cel:cel` is a dependency of this module only. A Java
  backend is mechanically possible behind `Check` but ships only against a named requirement. Function packs
  (libphonenumber-grade phone validation) are demand-gated and arrive as registered custom CEL functions.
  Checks are boolean predicates; the static message is assembled from the entry, never from the engine.
- **Compile at artifact-build, typed per position-type signature.** Tier-0 selectors are schema-enumerable;
  the artifact boundary compiles the predicate once per candidate signature (the root `this` shape included);
  zero candidates poisons the artifact. A candidate the predicate cannot type-check against is an
  *uncheckable branch* for the entry — excluded, never an error (the union/oneof rule: for
  `["null","string"]` with a string predicate the string branch is checked, the null branch is skipped, and
  poisoning does not false-positive on it); a configuration failure only when *no* candidate compiles.
  Per-record cost: zero compilation, ever.
- **No decimal or date in CEL — bind, don't smuggle.** `Decimal` → CEL `double` (exact for `|v| < 2^53`;
  documented approximation; equality predicates on decimals are meaningless in CEL — bounds and formats are
  fine); `Date` → `timestamp` at midnight UTC; `Uint` → CEL `uint` (exact to 2^64−1); `Null` → CEL `null`
  (null positions compile against a `null`-typed variable, so nonsense like `size(value)` is a build-time
  error, not a record-time surprise).
- **Multiplicity is explicit per entry.** `minMatches` is required (no default; `0` = when-present, `1` =
  required); `maxMatches` is optional (`0` asserts absence; omit = unbounded); non-negative, `min ≤ max`,
  rejected at binding otherwise. Cardinality failures are `ValidationProblem`s with locator `""` (the document
  as a whole — the RFC 6901 locator contract is never bent) and the entry's static message. Minimum and
  maximum cannot co-fire; at most one cardinality problem per entry; cardinality failures are emitted first,
  then check failures, each in configuration order, capped at 10.
- **`this` is the whole document.** Cross-field invariants (`this['end'] >= this['start']`) need no grammar
  change; one entry = one position-kind = one message.
- **Problems are data; the exception is elsewhere.** This module produces `ValidationProblem`s; the plugin
  throws `ValidationException` (spi.error) when problems exist — never `SchemaConformanceException`. The two
  are distinct failure classes by ruling.
- **No path-core leak, no format leak.** The entry holds the compiled `PathProgram` (that is the one
  path-core type this module needs); locators are plain strings end-to-end, as in the SPI.

## Using it

Javadoc is the contract — the package documentation (`validation.check`) states the compilation flow, the
failure semantics and the copy rules in one breath. Format plugins: build one `ValidationEntry` per configured
entry at configuration time (selector compiled there, fail-fast); at artifact-build time call
`CompiledValidation.typed` (or `untyped` for JSON) — catch the exceptions as configuration failures naming the
entry index; per member, walk matches, convert, `evaluate`, collect into a `ProblemCollector`, and throw
`ValidationException` from the plugin when problems exist. Do not restate the Javadoc here; this section
exists so you know where to read.

## See also

- the format path bindings (not yet landed) — they own the walk and produce the `Match`es
- `manipulation-spi` — `ValidationException`, `ValidationProblem`, `ParseOptions` (the sink bounds)
- `manipulation-path-core` — the selector grammar and RFC 6901 locators the entry holds
- `dev/plans/2026-12-domain-validation.md` — the owning plan; the Avro/Protobuf/JSON companions carry the
  per-format conversion matrices
- `docs/_modules/con-errors-and-failure-semantics.adoc` — the failure-message rule (option A)
