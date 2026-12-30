# Plan — Domain validation: Protobuf (`ProtobufDomainValidate`)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the framed mode is `SchemaResolution → ReadProtobuf → …` (the protobuf reader does not exist yet); the `Deframe` name is gone with the fused head. Failure-mode tables otherwise unchanged.


**Status:** proposed 2026-12-21. **Revised 2026-12-23** (entry grammar: kind-discriminated nested form; ADR
0026; the enum dual-type "warning" idiom is withdrawn — see Decision 7 below). **Amended 2026-12-24**
(framing moves to the head — `Deframe` strips framing once and the payload carries the schema identity;
`dev/plans/2026-12-framing-pipeline.md`, ADR 0027): the parse path below reads the deframed member via
`Payload.schemaKey()` and tag-reused artifact codecs; `ProtobufDomainValidate` never parses framing. Companion to
`2026-12-domain-validation.md` (the cross-format plan — message
policy, module architecture, compilation flow, min/max multiplicity, failure semantics); read that first. Depends on
`manipulation-path-core` (ADRs 0024/0025/0026), on `2026-12-protobuf-masking.md` (`manipulation-format-protobuf`, and its
`manipulation-protobuf-path` binding — land with or before this plan), and shares the value-codec knowledge
gathered in the field-encryption plan's hardening (uint64 bounds, open enums).

**Goal.** A `ProtobufDomainValidate` payload-scope plugin (nested in `ApplyTo`) that runs configured
`{path, checks}` entries against Confluent-framed Protobuf records, with position values converted
losslessly into the neutral `CheckValue` model. Example: `$.msisdn` with
`check: "value.matches('^\\+?[0-9]{10,15}$')"`:

```yaml
- path: $.msisdn
  code: msisdn-format
  minMatches: 1
  checks:
    - kind: string
      check: "value.matches('^\\+?[0-9]{10,15}$')"
      message: msisdn must be a well-formed international number
```

**Non-goals.** The cross-format non-goals apply (no expression language in the selector, no mutation, no Java
backend, no JSON). Protobuf-specific:

- No `google.protobuf.Any` unpacking; Any positions convert to a message-shaped `Map` of their fields
  (`@type` + payload bytes? no — bytes cannot carry the submessage without a second fetch; Any converts to a
  **opaque Bytes** of its serialized form? — no: Any is length-delimited embedded bytes; converting the Any
  position to `Bytes` of its *value* loses nothing but also tells the check nothing useful). Decided: **Any
  positions are opaque** — convert to the Any message-shaped `Map` (its declared fields: `type_url`,
  `value` bytes); checks see exactly the declared fields, no unpacking. Consistent with the masking plan.
- No Struct-aware dynamic traversal — Struct/Value are traversed mechanically as ordinary messages; WKT string
  sugar (e.g. `"1h30m"`) is not coerced.
- No `where:` selection in v1; the present-positions model is exactly the masking plan's (implicit-presence
  scalars absent on the wire are not checked; explicit `optional` at default **is** checked — it is on the wire).
- No field-number path segments (`#42` reserved/rejected, per path-core) — ruled 2026-12-21: names only for
  this version of the family; name renames break name-based entries but are caught loudly at artifact-build
  (zero candidates poisons the artifact) or per record under `minMatches: 1`; documented, not silent.

## Settled decisions (Protobuf-specific; the umbrella plan carries the shared ones)

1. **Parse path.** Identical to `ProtobufMask`/`SchemaRegistryValidate`, amended 2026-12-24: the `Deframe` head
   resolves the id (from the Confluent envelope or its protobuf flavor) and hands over a tree-backed payload
   tagged `(shell, id)` → `schemaForIdAsync(id)` → `(DescriptorPool, Descriptor)` artifact → pre-flight
   declared-items walk (`protobuf.maxDeclaredItems`, default on) → tag-reused `DynamicMessage` read — no decode
   added for validation, and no framing code in this plugin.
2. **Conversion matrix (Protobuf → `CheckValue`).** Per matched position, lazily, against the
   `FieldDescriptor`:

   | Protobuf position | CheckValue | CEL type | Note |
   |---|---|---|---|
   | `int32/64`, `sint32/64`, `sfixed32/64` | `Int(long)` | `int` | exact int64; zigzag/varint decoded by protobuf-java |
   | `uint32/64`, `fixed32/64` | `Uint(BigInteger)` | `uint` | **> `Long.MAX_VALUE` exact** — bounds via BigInteger, CEL `uint` ops |
   | `float`, `double` | `Double` | `double` | lossless up-cast only |
   | `bool` | `Bool` | `bool` | |
   | `string` | `String` | `string` | always valid UTF-8 post-parse (protobuf strings are UTF-8) — no invalid-UTF-8 case, unlike Avro |
   | `bytes` | `Bytes` | `bytes` | |
   | `enum` (known symbol) | `String` (symbol) | `string` | symbol name; position `FieldDescriptor` on `CheckContext` |
   | `enum` (unknown value, proto3 open enums) | `Int(int64 wire value)` | `int` | never a fabricated symbol; checks see the number |
   | `message` | `Map` (declaration order) | `map` | nested records recursive; WKT `Timestamp`/`Duration` convert to `Timestamp`/int-nanos pair per Decision 3 |
   | `Any` | `Map` (declared fields: `typeUrl`, `value` bytes) | `map` | opaque; no unpacking (non-goal) |
   | repeated field (element position) | `List` per element? No — each *element* is a position; the *repeated field* itself converts to `List` | element's type | walk visits elements; selecting the repeated position itself binds the whole `List` |
   | map field (entry position) | key/value per element; the map itself converts to `Map` | per key/value type | duplicate keys preserved on the wire, converted **last-wins** for check purposes (documented; mirrors readers) |
   | `oneof` member | branch value | member's type | position = member `FieldDescriptor`; sibling set clearing is a write concern (masking), not ours |

3. **WKT handling.** `google.protobuf.Timestamp` → `Timestamp(Instant)`; `Duration` → **`Int` of whole
   seconds? no** — `Duration` has seconds+nanos; convert to `Timestamp`-independent `Duration`-like `Int`?
   `CheckValue` gains no Duration kind: `Duration` converts to `Map` (`seconds`, `nanos`) and docs note the
   `Timestamp` case is the ergonomic one. `WrapperInt32` etc. → their scalar. `Struct`/`Value`/`ListValue`
   → mechanical `Map`/`List`. Proto3 `JsonValue`-style dynamic sugar: not coerced (non-goal).
4. **Present positions only** (masking plan's rule, restated): `getAllFields()` singular set + every repeated
   element + every map entry + explicit-optional at default. Implicit-presence scalars at default are not on
   the wire and are not checked — `value.size() == 0` cannot fire on a field that isn't there; `minMatches`
   (and `maxMatches`) count the entry's total match set, including implicit-presence absence. Explicit
   `optional string x = 1` at `""` **is** checked.
5. **`this` binding.** Whole converted document as a nested `Map` (declaration order), typed as the root
   message's map shape; `value` per position. Cross-field invariants as for Avro. Unknown fields are carried
   but unaddressable (they convert into *nothing* — absent from the Map; checks cannot see them; documented).
6. **Typed compile per candidate position + exhaustiveness** (umbrella Decision 6; ADR 0026): at artifact-build
   time the binding's schema walk enumerates every position each entry can match (message/repeated/map/oneof/WKT
   nesting all decidable); each admitting sub-check is compiled once per candidate position-type signature its
   `kind` set admits; **the candidate set must be covered** — every candidate admits at least one sub-check, and
   every sub-check admits at least one candidate, both failure classes reported in one complete artifact-build
   error. Zero candidates anywhere ⇒ artifact poisoned. `uint64` bound literals too big for `long` are legal
   in CEL source (uint literals).
7. **Enums are covered, not excepted.** An open enum admits two materialisations — `string` (known symbol) and
   `int` (unknown value, proto3). Under the nested grammar there is no special dual-type case and no
   warning-not-an-error consolation prize: the artifact-build enumerates the enum position once per
   materialisation. The entry must admit both — ordinarily two sub-checks (`kind: string` and `kind: int`;
   a predicate like `value == 'BETA'` compiles on `string` only, a predicate like `value > 14` on `int` only),
   or one sub-check with `kind: [string, int]` whose predicate is independently type-correct on **both**
   signatures (rare), or `kind: any`. An entry covering only one materialisation fails artifact build with the
   other named as the uncovered candidate. A proto2 closed enum enumerates as `string`-only.
8. **Duplicate map keys.** Wire preserves them; conversion is last-wins for checks (documented); a future
   `keys()`-style custom CEL function could expose multiplicity — demand-gated, noted in Open questions.

## Plugin behaviour (`ProtobufDomainValidate`)

Mirrors `ProtobufMask` plumbing minus mask pass:

- `Payload.Null` ⇒ reference-identical pass; `Payload.Empty` ⇒ permanent failure (fail closed).
- `Present` ⇒ the member deframed by the `Deframe` head (2026-12-24 amendment): tag-reused read via the
  artifact (topo-built `DescriptorPool`, `protobuf.maxDeclaredItems` on) → framing indexes already resolved the
  message `Descriptor` upstream → pre-flight + materialising parse → for each entry: walk (present positions) →
  convert (Decision 2) → evaluate cached program → collect problems (config order, ≤10) ⇒ none:
  reference-identical member; any:
  `ValidationException` permanent (umbrella Decision 1). Raw framed bytes with no `schemaKey()` ⇒ permanent
  ("deframing step not configured").
- Config v1: `service` (required), `treeType` (optional pin, `protobuf-dynamic`), `protobufMaxDecodedItems`
  (optional, feeds `formatLimits["protobuf.maxDeclaredItems"]`), `validations` (required, non-empty; entries
  `{path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}` — `minMatches` required per
  entry; `checks` non-empty; kinds from the closed CEL-name set; sub-check kinds pairwise disjoint per entry;
  sub-check admitted/unadmitted against the descriptor is an artifact-build configuration failure).
  Failure messages name path token + expected position type; never values.

## Task breakdown

1. **Conversion + plugin** — module + pom + README (internal; threat model): `CheckValues` converter (matrix
   above, with the > `Long.MAX_VALUE` uint64 and open-enum number cases first), `ProtobufDomainValidate`
   plugin; unit tests: full matrix (incl. duplicate map keys, unknown enum values, oneof branches, WKT
   `Timestamp`/`Duration`/wrappers, Any opacity, proto2 `required` positions — all checked — and proto3
   implicit-presence at default — not checked), `this` binding, artifact-build exhaustiveness (enum
   dual-materialisation: one-uncovered-materialisation rejected naming it; `kind: [string, int]` accepted;
   two sub-checks accepted; zero-candidate poisoning per message descriptor; uncovered/unreachable sub-checks
   reported in one pass), `minMatches`/`maxMatches` evaluation, config rejections (empty `validations`, empty
   `checks`, unknown kind, overlapping sub-check kinds, oversized expression).
2. **IT + docs** — `ProtobufDomainValidateIT` (produce-side pass/fail with `INVALID_RECORD` carrying locator +
   static message; hostile-interpolation payload asserted not to leak; unknown-enum-value record checked and
   passed; `minMatches: 1` rejects an absent position and `minMatches: 0` passes it; `maxMatches: 1` rejects a
   duplicated position; unrelated member untouched); proxy-user-reference entry; developer-guide
   ordering note (conformance → domain → mask); final sweep. (The umbrella plan's task 5 owns the
   cross-format IT/docs/ADR items and plan deletion.)

## Acceptance criteria

- Reference-identity on success (asserted). Any failing entry ⇒ permanent failure; `recordErrors` carry code +
  RFC 6901 locator + static message only (asserted with hostile interpolation payloads).
- `uint64` value `18446744073709551615` checks against a bound correctly (`value > uint('18446744073709551615' - 1)`
  or YAML-freeCEL uint literal) — exact, no truncation to `long` (asserted).
- Open-enum position holding undeclared value `17`: a two-sub-check entry (`kind: string` for the symbol
  materialisation + `kind: int` for the number materialisation) checks both — `value == 17` evaluates true on
  the number branch (asserted), `value == 'UNKNOWN_17'` cannot exist (asserted: no fabricated symbols). An
  entry covering only the string materialisation fails artifact build naming the uncovered `int` candidate
  (asserted).
- Implicit-presence scalar at default: entry selects nothing; `minMatches: 1` fails the record; `minMatches: 0`
  passes it (asserted both).
- Zero-candidate path (e.g. `$.nope`) poisons the artifact at first fetch; the same config under a different
  schema id behaves independently (asserted).
- `$.created.seconds` (Timestamp) checks an int position correctly; `Any` position checks its declared
  `typeUrl` only (asserted).

## Open questions

- `#42` field-number segments — ruled 2026-12-21: names only; the recorded follow-up is `name#42`
  (assertion modifier, protobuf-only, statically enforced at artifact-build, adopted only on proven need) and
  its multi-number form for tombstone-recreate fleets; see ADR 0024. Family-wide
  ADR at adoption time, per the protobuf plan.
- The remaining silent gap name-based selection cannot close: a selector matching a same-named field with a
  different number after tombstone-recreate — above is the answer when it's ever needed.
- Custom CEL function for duplicate-key multiplicity (`map_values_all(m)`?) — demand-gated.
- Editions `EXPLICIT` presence — behaviour identical to explicit `optional` by construction; editions vectors
  added to both Avro and Protobuf matrices when the editions work lands.
- Struct-aware traversal (`$.payload.card.number` over `google.protobuf.Struct`) — demand-gated (masking
  plan's open question); if approved, Struct becomes a mechanical map — conversion already handles it.
- `Duration` conversion to a first-class CheckValue kind — demand-gated; map-of-seconds/nanos documented meanwhile.
