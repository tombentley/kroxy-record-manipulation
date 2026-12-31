# Plan — Domain validation: Avro (`AvroDomainValidation`)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the parse-path plumbing reads `SchemaResolution → ReadAvro → …`; the `Present`-case references are now `SchemaTagged`/`Tree`. Failure-mode tables otherwise unchanged.


**Status:** proposed 2026-12-21. **Revised 2026-12-23** (entry grammar: kind-discriminated nested form; ADR
0026). **Amended 2026-12-24** (framing moves to the head — `Deframe` strips framing once and the payload carries
the schema identity; `dev/plans/2026-12-framing-pipeline.md`, ADR 0027): the parse path below reads the deframed
member via `Payload.schemaKey()` and tag-reused artifact codecs; `AvroDomainValidation` never parses framing. — read
`2026-12-domain-validation.md` first (it is the cross-format plan; all shared decisions changed there). Companion
to that plan; read it first. Depends on
`manipulation-path-core` (ADRs 0024/0025/0026) and on `2026-12-avro-masking.md`'s `manipulation-avro-path` binding (lands with or
before this plan; if masking is descoped, the binding lands standalone — this plan does not duplicate it).

**2026-12-29 update:** tasks 1 and 2 landed (`manipulation-avro-path`, `manipulation-avro-validate`;
`AvroDomainValidationIT` — now also asserting the `maxMatches: 0` absence assertion, per the umbrella acceptance
criteria). The docs entry landed with the umbrella's closing change.

**Goal.** An `AvroDomainValidation` payload-scope plugin (nested in `ApplyTo`) that runs configured
`{path, checks}` entries against Confluent-framed Avro records, with position values converted
losslessly into the neutral `CheckValue` model. Example: `$.card.number` on a `["null","string"]` position —

```yaml
- path: $.card.number
  code: card-number-format
  minMatches: 1
  checks:
    - kind: string
      check: "value.matches('^[0-9]{12,19}$')"
      message: card number must be 12-19 digits
    - kind: "null"
      check: "true"             # explicit: the member may carry no card number on the wire
```

**Non-goals.** The cross-format non-goals apply (no expression language in the selector, no mutation, no Java
backend, no JSON). Avro-specific:

- No support for Avro `ValidatingDatumReader`-style *coercion* checks — conformance is
  `SchemaRegistryValidate`'s job (run it first, same record path).
- No Schema-evolution/reader-schema modes — the writer's schema is the position's schema, always.
- No `null`-valued-record handling beyond the presence model (tombstones pass, reference-identical).
- No implicit branch skipping: the 2026-12-21 "uncheckable branch → pass silently" rule is withdrawn
  (ADR 0026). Every branch the schema can produce must be covered by an explicit `kind:` sub-check, or by
  `kind: any`.

## Settled decisions (Avro-specific; the umbrella plan carries the shared ones)

1. **Parse path.** Identical to `AvroRedaction`/`SchemaRegistryValidate`, amended 2026-12-24: the `Deframe` head
   resolves the id once and hands over a tree-backed payload tagged `(shell, id)` →
   `client.schemaForIdAsync` (coalesced, poison-cached per `(schemaId, flavor)`) → `AvroSchemaParser` artifact
   (pre-flight walk on; `avroMaxDecodedItems` honoured) → tag-reused `GenericRecord` read. The parse budget is
   the parse budget; validation adds no decode.
2. **Conversion matrix (Avro → `CheckValue`).** Per *matched position*, lazily, against the position schema:

   | Avro position | CheckValue | CEL type | Note |
   |---|---|---|---|
   | `string` (`Utf8`) | `String` | `string` | invalid UTF-8 bytes → **conversion failure** (permanent, locator + position only, never bytes) |
   | `enum` | `String` (symbol) | `string` | position schema carried on `CheckContext` for custom functions |
   | `int`, `long` | `Int(long)` | `int` | exact |
   | `float`, `double` | `Double` | `double` | lossless up-cast only |
   | `boolean` | `Bool` | `bool` | |
   | `bytes`, `fixed` | `Bytes` | `bytes` | `fixed` size from schema (position token carries it) |
   | `int` (logical `date`) | `Date(LocalDate)` | `timestamp` (UTC midnight) | cel has no date type; midnight-UTC timestamp, documented |
   | `int`/`long` (logical `time-*`) | `Int`/`Timestamp` | `int`/`timestamp` | time-millis/micros as raw ints; logical timestamps as `Timestamp` |
   | `long` (logical `timestamp-*`) | `Timestamp(Instant)` | `timestamp` | millis/micros exact; nanos rounded from micros |
   | `bytes` (logical `decimal`) | `Decimal(BigDecimal)` | `double` | exact in model; **CEL double approximation** (see umbrella Decision 3) — scale/precision caveats documented; bounds/formats recommended, exact equality warned against |
   | `null` | `Null` | `null` | |
   | `union` | branch value | branch's type | branch resolved via `GenericData.get().resolveUnion`, same rule as masking; `position()` on `CheckContext` is the branch schema, not the union |
   | `record` | `Map` (declaration order) | `map` | field order = schema order |
   | `array` | `List` | `list` | element conversion recursive |
   | `map` | `Map` | `map` | duplicate wire keys → last-wins for check purposes (documented; mirrors readers) |

   Enum symbols that are not declared (foreign datum via custom deserialisation) cannot exist post-conformance
   — the parse artifact rejects them — so no unknown-enum case, unlike Protobuf.
3. **Present positions only.** Avro's parsed tree carries implicit presence: a field absent on the wire is a
   default in `GenericRecord` but **is not checked** (get returns the default — indistinguishable; the walk
   distinguishes by what the wire carried only for explicit unions). Precise rule, documented: the walk visits
   fields present in the datum; implicit-default scalars that were never put are skipped. (Same rule as
   `AvroRedaction`, same documentation.)
4. **`this` binding.** The whole converted document (`record` → `Map` recursively) is bound as `this` in every
   entry's expression, typed as the root record's map shape; `value` is bound per position as above. Cross-field
   invariants (`this['end'] >= this['start']`) need no path changes. Union branches anywhere in `this` convert
   per Decision 2, recursively.
5. **Typed compile per candidate position + exhaustiveness** (umbrella Decision 6; ADR 0026): at artifact-build
   time the binding's walk is replayed *over the schema* (not the datum) to enumerate every position each entry
   can match; each admitting sub-check is compiled once per candidate position-type signature its `kind` set
   admits; **the candidate set must be covered** — every candidate admits at least one sub-check, and every
   sub-check admits at least one candidate, both failure classes reported in the same complete artifact-build
   error. Zero candidates poisons the artifact. Wildcards and deep scans
   enumerate the same way (every subtree position is a candidate).
6. **Union branches are explicit sub-checks — never skipped.** The candidate enumeration walks union branches;
   each branch is a candidate position signature. A predicate compiled against one branch never coerces to
   another — but under the nested grammar there is no implicit skip at all: every branch the schema can admit
   must be covered by an explicit `kind:` sub-check (`null` included), or by `kind: any`, and the artifact
   build reports an uncovered candidate as a configuration failure. The 2026-12-21 "null branches are
   uncheckable positions for that entry" rule is withdrawn (ADR 0026 §Decision.9). `minMatches`/`maxMatches`
   count the entry's total match set across branches, uniformly (umbrella Decision 7).
7. **`Int` overflow semantics in checks:** exact int64; a YAML/JSON-config-authored bound like
   `value > 9223372036854775807` is a compile error (out of CEL int range) — surfaced at artifact build, not
   swallowed.
8. **Timestamps.** `timestamp-millis` keeps exact millis; `timestamp-micros` rounds to nanos-from-micros
   exactly (`Instant` supports micros); no `float` smuggling anywhere.

## Plugin behaviour (`AvroDomainValidation`)

Mirrors `AvroRedaction` plumbing minus mask pass:

- `Payload.Null` ⇒ reference-identical pass; `Payload.Empty` ⇒ permanent failure (fail closed).
- `Present` ⇒ the member deframed by the `Deframe` head (2026-12-24 amendment): tag-reused artifact read
  (one parse per member across the chain) → for each entry: walk
  (`manipulation-avro-path`) → convert (Decision 2) → evaluate cached program → collect problems (config
  order, ≤10) ⇒ none: reference-identical member; any: `ValidationException` permanent (umbrella
  Decision 1). Raw framed bytes with no `schemaKey()` ⇒ permanent ("deframing step not configured").
- Config v1: `service` (required), `treeType` (optional pin, `avro-generic`), `avroMaxDecodedItems` (optional),
  `validations` (required, non-empty; entries
  `{path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}` —
  `minMatches` required per entry; `checks` non-empty; kinds from the closed CEL-name set; sub-check kinds
  pairwise disjoint per entry; sub-check admitted/unadmitted against the schema is an artifact-build
  configuration failure). Failure messages
  name path token + expected position type + schema id context via the artifact boundary — never values.

## Task breakdown

1. **Conversion + plugin** — module + pom + README (internal API; threat model): `CheckValues` converter (the
   full matrix above, invalid-UTF-8 and decimal-scale edge tests first), `AvroDomainValidation` plugin (config
   binding & startup validation, registry plumbing mirroring `SchemaRegistryValidate`, match→convert→check
   loop, problem assembly); unit tests: conversion matrix exhaustive (logical types, union branches, fixed,
   duplicate map keys), `this` binding over nested unions/records, artifact poisoning on zero candidates,
   exhaustiveness acceptance/rejection (uncovered candidate; unreachable sub-check — both reported),
   per-branch union checking, `kind` routing per candidate signature, `minMatches`/`maxMatches` evaluation,
   config rejections (empty `validations`, empty `checks`, missing `check`/`message`, unknown kind,
   overlapping sub-check kinds, oversized expression).
2. **IT + docs** — `AvroDomainValidationIT` (produce-side: pass-through on valid; `INVALID_RECORD` with locator +
   static message on invalid — asserted with values designed to leak into a naïve message; unrelated member
   untouched; zero-candidate poisoning; `minMatches: 1` rejects an absent required position); proxy-user-reference entry; developer-guide
   ordering note (conformance → domain → mask); final sweep. (The umbrella plan's task 5 owns the cross-format
   IT/docs/ADR items and plan deletion.)

## Acceptance criteria

- Reference-identity on success (asserted). Any failing entry ⇒ permanent failure; `recordErrors` carry code +
  RFC 6901 locator + static message only (asserted with hostile interpolation payloads).
- Invalid UTF-8 in a string position ⇒ permanent failure, locator + position type, no bytes (asserted).
- `$.meta.total` vs `this` cross-field invariant (`this['a'] + this['b'] == this['total']`) evaluates correctly
  on a conforming datum and fails correctly on a violating one.
- Union `["null","string"]` position selected by `$.card.number`: string branch checked, null branch covered by
  an explicit `kind: "null"` sub-check (asserted); an entry covering only `string` fails artifact build with the
  uncovered `null` candidate named (asserted); an entry with an unreachable `kind: "null"` against a bare `int`
  field fails artifact build with the unreachable sub-check named (asserted). Zero candidates poisoning does
  **not** fire for reachable-but-uncovered branches.
- Enum position: `kind: [string]` checks symbols; open-enum numbers are a separate materialisation noted in
  the conversion matrix; an entry with no admitting sub-check for the materialisation fails artifact build
  (asserted where the schema pins the enum).
- `decimal` position with scale 2 checks bounds correctly (`value >= 0.0` etc.); exact-equality documented as
  approximate; `timestamp-millis` `Instant` round-trips.
- Zero-candidate path poisons the artifact at first fetch; the same config against a different artifact behaves
  independently.

## Open questions

- Logical-type coverage extension: `uuid` → `String`? (java.util.UUID has no CEL type; string-checking is the
  pragmatic answer) — demand-gated, with custom function `is_uuid(value)` if it lands.
- Whether `AvroDomainValidation` should also enforce *number bounds from the schema itself* (e.g. Avro has no
  min/max — no) — no; domain checks belong here, typing belongs to conformance.
- Large-`bytes` positions checked with `size()` — allowed (CEL bytes size), zero conversion allocation for the
  no-op case only if the check can short-circuit pre-conversion; measure in #40 before optimising.
