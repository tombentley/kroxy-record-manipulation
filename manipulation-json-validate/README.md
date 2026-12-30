# manipulation-json-validate

The JSON domain-validation plugin: run business-domain checks — CEL predicates over configured paths — on
JSON record members in flight, as a payload-scope step.

## What this module does

**JsonDomainValidate** — a payload-scope plugin, nested in an `ApplyTo` step targeting `recordKey` and/or
`recordValue`. For each member it evaluates one or more *validation entries* — `{path, code?, minMatches,
maxMatches?, checks: [{kind, check, message}]}` — over the positions the entry's path selects, and fails the
member (permanently) if any sub-check does not hold. Two parse modes, discriminated by the presence of
`service` and by nothing else: with `service` the member is a resolved JSON member — a `SchemaResolution` (+ `ReadJson`) step ahead of
this one stripped the framing and tagged the payload (the tree is the carried one — no re-parse); without
`service` the member is unframed strict JSON. A member that was not resolved fails permanently with a message
naming the missing step. It never edits a member — on success the member is returned reference-identical; on
failure the member never forwards.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release with the
plans that consume it. Proxy Users configure the plugin by name (`JsonDomainValidate`); nothing outside this
repository consumes its Java types. Javadoc is the contract — the class Javadoc carries the configuration
blocks and the semantics. No Proxy User-facing identifier beyond the plugin name.

## Requirements

This module owns **no requirement IDs**. It is the JSON binding the domain-validation plans specify:
`dev/plans/2026-12-domain-validation.md` (the umbrella) and `dev/plans/2026-12-domain-validation-json.md`
(the companion, "task 2") cite this module for the plugin, the conversion matrix and the framed/unframed
modes; the shared multiplicity, failure-type and message-policy contracts live in
`manipulation-validation-check` and `manipulation-core`. Do not mint IDs for check, multiplicity or failure
semantics here — the owning plans cite the modules instead.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (the classpath-ownership
accepted risk is the project's top-level decision — the Proxy User owns the classpath). **Untrusted:** Kafka
clients, the schema registry, and record bytes — attacker-controllable input.

There is no sandboxing of plugins and no semi-trusted tier. Values flow only into a closed, terminating, no-I/O
expression engine (RE2-backed regex, no recursion, 4 KiB source cap, structural termination, 1024 walk depth);
a hostile producer can at worst fail the record permanently (fail closed — the point) or burn CPU proportional
to the tree.

| Threat | Mitigation |
|---|---|
| Record bytes cause a permanent failure | That is the design: a business-rule violation fails the member, `onError` policy governs |
| Expression engine abuse (ReDoS, runaway evaluation) | RE2-backed regex in `matches`; no recursion; comprehensions bounded by the real collection sizes; 1024 walk depth; 4 KiB source cap per sub-check |
| Payload content leaks into logs/`recordErrors`/exception messages | Static messages only — the sub-check's configured `message`, verbatim; code + bounded (256, escaped) RFC 6901 locator; no payload bytes in any message class this plugin emits |
| Hostile configuration (pathological paths, huge entry lists) | Selector grammar is Tier-0 and compiled at startup (fail-fast); a compile-time warning past ~100 entries; no cap — config budget is the Proxy User's |
| Framed member whose schema is broken or whose id is unknown | Unknown id / uncompilable schema → permanent (poison-cached at the registry client); registry 5xx → temporary; nothing is re-fetched per record beyond the shared cache |
| Out-of-range numerics (`BigIntegerNode` beyond int64/uint64) | Lossless-or-fails: a position beyond the model is a permanent conversion failure naming the locator and node class, never the value |
| Registry outage blocks records on the assembly thread | Never happens: fetch and compilation run on the client's executor; the calling thread never blocks; per-id coalescing and bounded caches |
| Deep scan (`$..postcode`) cost on large trees | O(nodes) per entry — the Proxy User's CPU, bounded by the tree ceiling; documented, accepted |
| `this` document conversion forces O(tree) work per member | Documented: in untyped mode the whole converted document backs the `this` binding (converted once per member, lazily, on the first position actually checked); zero-match members pay nothing |
| Uncovered/unreachable checks under a pinning schema slip through silently | **Best-effort warning, never an error** (the JSON ruling — no exhaustiveness in JSON): when a framed schema pins a selected position to a CEL-mappable type set, the artifact logs a warning naming the entry; `minMatches: 1` remains the only hard presence guard |

**Not a boundary:** the framed mode's registry is consulted for schema resolution only — a Proxy User who wants
schema conformance enforced must run `SchemaValidation` ahead of this step (this plugin never re-checks
conformance).
**Not a boundary:** JSON has no schema position typing — `kind:` is a runtime node-class filter (fail-open), and
JSON has no artifact-build exhaustiveness, by design (see Architecture and decisions).

## Architecture and decisions

- **`manipulation-json-path` (the walk) → `manipulation-validation-check` (the engine) ← this plugin.** The
  plugin owns configuration binding (`service`-discriminated framed/unframed modes), the `JsonNode` →
  `CheckValue` conversion matrix (Decision 4 of the JSON plan), the untyped `CompiledValidation` compilation at
  plugin-init time, multiplicity accounting, problem assembly and the framed-mode plumbing. It never
  re-implements the path grammar or the engine.
- **Two parse modes, one discriminator: `service`.** Presence declares the framed mode — and nothing else. In
  the framed mode the member must arrive resolved (the tree is tag-reused from the read step — zero parses in this
  step); absent `service`, the member is unframed strict JSON (framed bytes fail as malformed JSON, fail closed).
  A member that was not resolved fails permanently naming the missing step. There is no half-framed ambiguity.
- **Untyped compilation at plugin-init, deliberately.** JSON has no schema position types, so checks compile
  once at configuration time against a `dyn` environment (`value: dyn`, `this: dyn`). There is no artifact-build
  exhaustiveness and no zero-candidate poisoning — `minMatches` is the presence guard. Everything the checker
  can prove without type information (syntax, arity, undefined functions, misspelled `value`/`this`) fails
  startup naming the entry index; everything else is a runtime `false` (or an engine error mapped to a static
  failing outcome) at record time — never a thrown exception, never compiler state on the hot path.
- **`kind:` is a runtime node-class filter — fail-open, not fail-closed (owner ruling 2026-12-23).** A matched
  node no sub-check admits is skipped silently; the position still counts toward the match set. A record that
  carries a postcode as an *integer* is not a domain-validation failure — `minMatches: 1` passes it; a record
  with no postcode at all fails it. A Proxy User migrating from the typed formats changes one plugin name and
  reads the two documented asymmetries (kind is a runtime filter; no exhaustiveness).
- **Cross-field invariants over `this` need explicit conversion in the untyped environment.** `this` is `dyn`;
  a bare `dyn >= dyn` has no CEL overload. Write `int(this['end']) >= int(this['start'])`, or equality
  predicates (`this['a'] == this['b']` — equality is defined on all dynamic types).
- **The framed mode consults the registry for resolution, and the schema only for a best-effort warning.** The
  schema (via `schemaForIdAsync`, fetch-coalesced, poison-cached per (id, flavor)) is used solely to log a
  warning naming the entry when a position it pins is covered by no sub-check (or a sub-check is admitted by no
  pinned position). The analysis is deliberately lossy-when-uncertain: `additionalProperties`,
  `patternProperties`, open objects, remote `$ref`s and unknown keywords yield no claims at all — the warning
  is never an error and never poisons an artifact. `minMatches: 1` is the only hard presence guard.
- **Conversion matrix is exact (lossless-or-fails).** `DecimalNode` is kept exactly (`BigDecimal` model — a
  `Decimal('123456789012345678.90')` bound compares exactly; `1e400` parses and checks as an exact decimal);
  `BigIntegerNode` fits `Int` within int64, `Uint` beyond (exact), else conversion failure naming locator and
  node class (never the value). `DoubleNode` is reachable only under a mapper relaxation — the strict codec
  produces `DecimalNode` for every non-integer literal.
- **Reference-identical on success; `ValidationException` (problems are data) on failure.** Multiplicity is
  per-entry, counted at walk time over all branches, whatever the kind filter admits; `maxMatches` failures
  still check every element; cardinality failures carry locator `""` and the first sub-check's message; check
  failures carry the RFC 6901 locator and the failing sub-check's static message; cardinality problems are
  reported before check failures; the total is capped at 10.
- **Metrics.** The pipeline's standard failure accounting applies (a failing record is counted by the filter's
  `manipulation.errors` machinery); this plugin deliberately emits no per-plugin meter of its own — a
  `{plugin, outcome}` contract is an open question for the domain-validation family and lands with its docs
  sweep, not here.
- **`DoubleNode` in the matrix is relaxation-only** (`USE_FLOAT_FOR_DOUBLE`); documented, same rule as
  `con-numbers-in-trees`. `MissingNode` (which the strict codec never produces) is treated as `Null`.
- **`this` document conversion is once per member, lazily** — the whole converted member tree backs the `this`
  binding; members with no matched position never pay for it.

## Using it

Configure the plugin nested in an `ApplyTo` targeting the member — see the class Javadoc for the exact YAML
(`validations`, `service`, `treeType`, the codec overrides). Javadoc is the contract; this README is the map.
Behaviour of the two modes, the presence semantics, and the `minMatches`/`maxMatches` multiplicity idioms are
documented where the entries are configured.

## See also

- `manipulation-json-path` — the walk and the RFC 6901 locator the plugin consumes
- `manipulation-validation-check` — the engine (`CheckValue`, `CompiledValidation.untyped`, `ProblemCollector`)
- `manipulation-format-json-jackson2` — the strict codec and the compiled JSON schema artifact (`JsonSchemaParser`)
- `manipulation-registry-confluent`, `manipulation-core` — the Confluent framing and the registry client/cache
- `docs/plugin-developer-guide.adoc` — authoring validations; `docs/_modules/con-errors-and-failure-semantics.adoc` — the failure model
- `dev/plans/2026-12-domain-validation-json.md` — the plan task this module lands; `dev/plans/2026-12-domain-validation.md` — the umbrella
- `dev/adrs/0026-domain-validation-kind-discriminated-checks.md` — the kind-discriminated grammar and the JSON ruling
