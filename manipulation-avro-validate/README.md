# manipulation-avro-validate

The Avro domain-validation plugin: run business-domain checks — CEL predicates over configured paths — on
Resolved Avro record members in flight, as a payload-scope step.

## What this module does

**AvroDomainValidate** — a payload-scope plugin, nested in an `ApplyTo` step targeting `recordKey` and/or
`recordValue`, behind a `SchemaResolution` (+ `ReadAvro`) step in the same pipeline. For each member it evaluates one or more *validation entries* — `{path, code?, minMatches,
maxMatches?, checks: [{kind, check, message}]}` — over the positions the entry's path selects, and fails the
member (permanently) if any sub-check does not hold. The member arrives resolved — the schema identity rides
the payload (`Payload#schemaId()`) — and the datum is the tree the read step decoded, reached through
`Payload#tree()`: no re-parse, no registry call, no codec reconstruction. The carried entry is authoritative —
the artifact the resolving step compiled supplies the per-position typing, the poison checks and an
admissibility gate. A member that was not resolved fails permanently naming the missing step. It never edits a
member — on success the member is returned reference-identical; on failure the member never forwards.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release with the
plans that consume it. Proxy Users configure the plugin by name (`AvroDomainValidate`); nothing outside this
repository consumes its Java types. Javadoc is the contract — the class Javadoc carries the configuration
blocks and the semantics. No Proxy User-facing identifier beyond the plugin name.

## Requirements

This module owns **no requirement IDs**. It is the Avro binding the domain-validation plans specify:
`dev/plans/2026-12-domain-validation.md` (the umbrella) and `dev/plans/2026-12-domain-validation-avro.md`
(the companion, "task 1") cite this module for the plugin, the conversion matrix, exhaustiveness and the
per-artifact typed compilation; the shared multiplicity, failure-type and message-policy contracts live in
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
| Payload content leaks into logs/`recordErrors`/exception messages | Static messages only — the sub-check's configured `message`, verbatim; code + bounded (256, escaped) RFC 6901 locator; no payload bytes in any message class this plugin emits — including conversion failures, which name the Avro position type only |
| Hostile configuration (dead paths, under-covered unions) | Zero-candidate or under-covered entries **poison the artifact** at first use: permanent failure naming entry + schema id, every record under that artifact fails identically; unreachable sub-check or uncovered candidate reported in the same pass; `kind: any` is the only opt-out (logged per artifact build) |
| Schema drift widening a union under a pinned config | Same poison verdict, deliberately — fail closed until the config covers the new branch; remedies are `kind: any` or explicit catch-alls, never weaker enforcement (owner ruling 2026-12-23; ADR 0026) |
| Record bytes cannot even decode | The head fails the member as `SchemaConformanceException` before it arrives here; a member whose tree is not admissible to its schema (a foreign or mis-shaped datum) fails with a `SchemaConformanceException` at the admissibility gate, before any position is walked |
| Out-of-range numerics / float smuggling | Lossless-or-fails: everything up-casts exactly; decimals are exact in the model (CEL double approximation, documented); no silent narrowing anywhere in the matrix |
| Invalid UTF-8 in a string position | Permanent failure naming locator + position type (`string`), never the bytes — the JDK replacement character is never handed to a check at a matched position; the `this` document decodes leniently by design (see Architecture and decisions) |
| Deep scan (`$..cvv`) cost on large trees | O(nodes) per entry, bounded by the tree ceiling — the Proxy User's CPU; documented, accepted |
| `this` document conversion forces O(tree) work per member | Once per member, lazily, only if at least one matched position is actually checked; members with no matched position pay nothing |
| Registry outage | This step performs no registry I/O — the carried entry rides the payload; the resolving step's fetch is the only contact, on the client's executor, coalesced and bounded |
| An artifact's checks are rebuilt per record | Never: per-`(schemaId, flavor)` compilation cached, bounded (256 pairs), poison verdicts cached with it; the record path performs no compilation |

**Not a boundary:** the carried entry is authoritative and no registry call happens here — a Proxy User who wants schema
conformance enforced must run `SchemaValidation` ahead of this step (this plugin never re-checks conformance —
conformance is the previous steps' job; a payload that does not conform fails at the read step, or at
`SchemaValidation`).
**Not a boundary:** exhaustiveness is strict and permanent by design — see Architecture and decisions; an
under-covered entry is a configuration fault, not a tolerated drift.

## Architecture and decisions

- **`manipulation-avro-path` (the walk) → `manipulation-validation-check` (the engine) ← this plugin.** The
  plugin owns configuration binding, the Avro → `CheckValue` conversion matrix (Decision 2 of the Avro plan),
  the per-artifact typed compilation (exhaustiveness) and its cache/poison policy, the carried-entry plumbing and
  problem assembly. It never re-implements the path grammar or the engine.
- **Typed compilation at artifact build, strict and permanent.** At the first record under a
  `(schemaId, flavor)` pair, each entry is compiled once per candidate position-type signature the schema can
  produce (`AvroSchemaEnumeration#candidateSchemas`). Every candidate must be admitted by a sub-check and every
  sub-check must be admitted by a candidate — both failure classes reported together as one configuration
  failure, and the artifact is poisoned: first record and every later record fail permanently naming entry +
  schema id. `minMatches: 0` does not rescue a zero-candidate path. `kind: any` is the only opt-out (a warning
  is logged per artifact build that uses one). Union branches are explicit sub-check territory — never skipped;
  an under-covered branch poisons too (owner rulings 2026-12-21/2026-12-23; ADR 0026).
- **The per-artifact cache is the plugin's own** (bounded 256 pairs, access-order) — the registry has no
  hook to compile checks at fetch time. Poison verdicts are cached with the compilation; a different artifact
  is unaffected.
- **Conversion matrix is exact (lossless-or-fails).** `int`/`long` (and logical `time-millis`/`time-micros`)
  stay raw ints; `date` → `Date` (epoch-day, CEL timestamp midnight-UTC); `timestamp-millis`/`timestamp-micros`/`timestamp-nanos`
  → `Instant` (micros/nanos exact — nanos-from-micros); enums → symbol strings; `bytes`/`fixed` → `Bytes`
  (fixed carries no logical type — a fixed with a decimal logical type materialises as bytes, matching the
  matrix); `bytes`+`decimal` → exact `Decimal` (CEL approximates as double — exact equality on decimals is
  meaningless there; use bounds); `float`/`double` up-cast only; records/maps → `Map` in field declaration
  order; arrays → `List`; duplicate wire map keys are last-wins (the reader's rule). Union branches resolve via
  `GenericData.get().resolveUnion`, as masking does; `CheckContext#position()` is the branch schema, never the
  union.
- **Matched positions decode UTF-8 strictly; the `this` document decodes leniently.** Avro readers copy string
  bytes without validating them — a matched position with malformed UTF-8 fails permanently (locator + position
  type, never bytes); the document exists to give expressions context, so it replaces malformed sequences with
  U+FFFD instead — a check that must not see a replacement character selects the position.
- **Presence rules, precisely.** Every schema-declared record field is a position — the reader materialises
  all of them, including reader-defaults no wire ever carried (indistinguishable). A map key absent from the
  datum and an out-of-range array index are no positions; a union slot holding null *is* a position (an
  explicit wire null, `kind: null` territory). Absent member (tombstone) ⇒ reference-identical pass without
  inspection.
- **Reference-identical on success; `ValidationException` (problems are data) on failure.** Multiplicity is
  per-entry, counted at walk time over all branches; `maxMatches` failures still check every element;
  cardinality failures carry locator `""` and the first sub-check's static message; check failures carry the
  RFC 6901 locator and the failing sub-check's static message; cardinality problems first; cap 10.
- **Ordering is the Proxy User's to compose:** conformance → domain validation → masking/encryption. This
  plugin cannot enforce it — the developer guide and the proxy-user-reference state it.
- **No SPI change** — new internal module; `ValidationException` already landed with the engine task.

## Using it

Configure the plugin nested in an `ApplyTo` targeting the member — see the class Javadoc for the exact YAML
(`treeType`, the `validations` entries). Javadoc is the contract; this README
is the map. A union-typed position selected by a path requires every branch covered by a sub-check (or
`kind: any`) — start from the plan's `$.card.number` example.

## See also

- `manipulation-avro-path` — the walk, the locator shape and the schema-enumeration mode the plugin consumes
- `manipulation-validation-check` — the engine (`CheckValue`, `CompiledValidation.typed`, `ProblemCollector`)
- `manipulation-format-avro-generic` — the strict `AvroSchemaParser` artifact and the built-in `AVRO` compiler
- `manipulation-registry-confluent`, `manipulation-core` — the Confluent framing and the registry client/cache (used at the resolving step; this step never calls it)
- `manipulation-json-validate` — the sibling JSON binding (untyped compile; documented asymmetries)
- `docs/plugin-developer-guide.adoc` — authoring validations; `docs/_modules/con-errors-and-failure-semantics.adoc` — the failure model
- `dev/plans/2026-12-domain-validation-avro.md` — the plan this module lands; `dev/plans/2026-12-domain-validation.md` — the umbrella
- `dev/adrs/0026-domain-validation-kind-discriminated-checks.md` — the kind-discriminated grammar and exhaustiveness
