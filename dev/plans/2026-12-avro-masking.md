# Plan — Avro data masking (path selection for generic Avro trees)

**Status:** proposed 2026-12-21.

**Goal.** A Proxy User masks selected parts of Confluent-framed Avro records in flight: the schema is
loaded from the registry (the #31 machinery), the payload is deserialized into the Avro generic tree, and
each configured *mask* — a binding `{path, with}` — replaces the values the path selects. Worked example:
`$.card.number` → `"0000-0000-0000-0000"`, `$..cvv` → `"000"`. The masked datum is re-encoded with the
*same* schema, so it stays schema-valid by construction.

**Non-goals.**

- No field-level encryption, no header ciphertexts. But the **locator keeps that door open** (below).
- No filters / slices / selector unions / script expressions in v1 (`[?(@.kind == 'CREDIT_CARD')]` is a
  demand-gated follow-up). v1 is `$`, `.name`, `['name']`, `*`, `..name`, `..*`, `[n]`.
- No determinism feature (seeded tokenization/HMAC) — later.
- The validation-locator follow-up (#38: `AvroSchemaParser` emitting a path instead of `/`) is **not** in
  this plan; it adopts the locator from task 1 once it exists.
- No Avro codec (`PayloadCodec`) — the plugin hand-rolls the encode; the codec plan absorbs it later.
  Likewise #14 (memo) and #41 (tree-reuse) are out of scope.
- Nothing for JSON/Protobuf — JSON keeps its `JsonApplyPatch`/`JsonRemoveProperties` model.

## Settled decisions (from the pre-plan thrash, 2026-12-21)

- **Selection engine: our own grammar**, an RFC 9535-flavoured subset. Rejected with reasons: **CEL**
  (ideal predicate layer, but no address-of/location model — it sits *behind* our tree walk, adds
  ANTLR+protobuf+Guava+RE2/J, and removes none of the work; possible optional predicate backend later,
  behind an internal interface); **Jayway JsonPath** (legacy non-9535 dialect, `GenericRecord` needs a
  custom `JsonProvider` shim, emits Jayway-syntax paths not RFC 6901, known-vulnerability listings);
  **JMESPath** (read-only, values not locations); **JSONata** (heavy, JsonNode-only, no locations);
  **RFC 6901 alone** (locator format, too weak as selector — no wildcards); script engines (sandboxing).
- **Two new modules.** `manipulation-avro-path` (grammar/evaluator/locator library; no registry deps —
  reusable by `manipulation-format-avro-generic` for #38) and `manipulation-avro-mask` (the `AvroMask`
  plugin; depends on `manipulation-schema-registry`, `manipulation-format-avro-generic`,
  `manipulation-framing-confluent`, `manipulation-avro-path`).
- **Zero SPI changes.** New plugin, new library; payload-scope steps are composed with existing
  `ApplyTo`/`Chain`. Both modules unfrozen; `manipulation-avro-path` is internal (not SPI-policy covered).
- **Masking is schema-preserving by construction** — replacements are coerced to the position's schema;
  the same schema re-encodes the tree. That is also why the "encryption-in-a-header" future works: the
  locator tells the decryption path where each ciphertext goes back.

## The locator (semi-constraint, kept)

Every match reports an **RFC 6901 JSON Pointer** (`""` = root; `~0`/`~1` escaping for `~`/`/`; decimal
indices). Record field → field name; map key → escaped key; array item → index; unions contribute no
segment (Avro's tree carries no union wrapper). The library keeps locators **unbounded** — bounded only
at the `ValidationProblem` boundary (256, with `…`) — so the future encryption header can carry full
path locators. Deliberate properties and limits, to be documented in the module README: unambiguous only
where map keys are unique along the path (Avro permits duplicate wire keys; reader last-wins); control
characters in keys pass through raw — escaping is the sink's job. This is the same RFC 6901 shape the JSON
artifacts use, reusable for #38. Selector segments and locator segments share one vocabulary, and the
selector grammar is a superset of RFC 6901 — the "standard locator syntax for Avro" semi-constraint is
satisfied exactly, and "selector ⊇ locator" keeps one parser for both directions.

## Selector grammar (v1, RFC 9535 subset)

| Token | Meaning |
|---|---|
| `$` | root; must be first |
| `.name` | record field / map key (raw string; `..` handling below) |
| `['name']` | same, bracket-quoted (single quotes; `\'` and `\\` escapes) |
| `*` | wildcard wherever a selector is expected — all field values / map values / array items |
| `..name`, `..*` | deep scan — apply the segment at every depth |
| `[n]` | array index; non-negative; negative rejected at compile (JsonRemoveProperties precedent) |

Whitespace insignificant. Compile errors throw at startup; the plugin wraps them in
`PluginConfigurationException` naming the mask entry index. **Exclusions, documented:** filters,
slices, `[a,b]` unions, scripts — v1 has no expression language at all, so termination is structural
(tree walk, depth-capped at 1024 defensively) and there is nothing to ReDoS (no regex anywhere; #35 does
not apply).

## Replacement values (`with`) — YAML literal, coerced per position schema

`with` binds as a Jackson `JsonNode` (like `JsonApplyPatch`). Coercion (against the position schema carried
through the walk, union = first matching branch, documented):

- integer → `int` (in range) / `long` (in range); number → `float` / `double` (no narrowing to int/long);
- boolean → `boolean`; string → `string` (as `Utf8`-compatible `CharSequence`), or `enum` (symbol must
  exist in the enum), or `decimal` (BigDecimal; `scale()` must fit the schema's decimal scale);
- `withBase64` (a sibling key, mutually exclusive with `with`, same mask entry) → `bytes` / `fixed`
  (length checked against `fixed` size);
- `null` → `null` (only into nullable positions);
- YAML container → `record` / `array` / `map`, recursively coerced (object keys → field names/map keys;
  extra fields are an error, missing fields an error — no defaults invented);
- `union` → first declaration-order branch the value coerces to; no match → failure.

Coercion failure is a **permanent** step failure whose message names the locator and the expected type —
never values (project policy; the locator carries property/key names only, the accepted residual). A whole
subtree may be replaced with a conforming YAML literal (e.g. `$.meta` → `{owner: "***"}`).

## Plugin behaviour (`AvroMask`, payload-scope, nested in `ApplyTo`)

Mirrors `SchemaRegistryValidate`'s plumbing, minus validate-only extras: `Payload.Null` passes through
reference-identical (no inspection — tombstone/keyless, the presence-model default); `Payload.Empty` fails
closed; `Present` → `ConfluentFraming.require` → `client.schemaForIdAsync(id)` (fetch coalesced, compile at
fetch time, poison-cached per (id, flavor), executor-isolated) → parse with the artifact → mask pass →
unless nothing matched, re-encode (`GenericDatumWriter`) and re-frame (`ConfluentFraming.frame`, same id) →
`Result.value(Payload.ofBytes(framed))`.

- **No match → member returned reference-identical** (byte-splice property preserved; zero encode cost).
- Untouched sibling slots are never copied; matched slots are mutated in place on the owned tree.
- Frame absent → permanent; registry 5xx/unreachable → temporary; conformance problems →
  `SchemaConformanceException` (static messages; never registry text); coercion failure → permanent.
- Non-conformant payload → the member fails; it is never partially masked and never forwarded.
- `masks` apply in configured order; overlapping selections: last write wins (documented).
- Config v1: `service` (required), `treeType` (optional token pin; single-compiler-per-raw-type rule),
  `avroMaxDecodedItems` (optional; enforced by the artifact), `masks` (required, non-empty list of
  `{path, with | withBase64}`). Step-level `compilerDefaults` are deliberately **not** in v1 (the
  codec plan / a follow-up adds them if demanded).
- Failure messages name paths and types from configuration, never payload values.

## Architecture and decisions

- **Layer split.** `manipulation-avro-path`: compiled `AvroPath` (thread-safe), schema-context tree walk
  (record field schemas by name/index; array element via `getSchema().getElementType()`; map value schema
  from the enclosing context — maps carry no schema themselves; union branch via
  `GenericData.get().resolveUnion`; decimal via the schema's `LogicalType`). API:
  `forEachMatch(root, schema, Match)` where `Match` exposes `locator()` (RFC 6901 `String`), `value()`,
  `schema()` and `replace(Object)`; depth cap 1024. No Avro-container mutation helpers beyond
  `Record.put`/`List.set`/`Map.put`/`EnumSymbol` construction — the walker never encodes.
- The **plugin never sees registry content** beyond the compiled artifact — same posture as #31.
- **Dependency direction.** Plugin depends on the registry/framing modules (like `SchemaRegistryValidate`);
  the path library depends on Avro only. `format-avro-generic` does **not** depend on either new module
  yet (that is #38's PR).
- **Duplication accepted:** the encode path duplicates ~30 lines of what the codec plan wants; the codec
  plan absorbs the plugin onto a `PayloadCodec` later. Note in the module README.
- New modules → READMEs per AGENTS.md; `docs` proxy-user-reference gains an `AvroMask` entry;
  spi-compatibility.adoc records "no SPI change".
- Kafka ITs: mock registry (`manipulation-it/.../MockRegistry`), produce Confluent-framed Avro, assert at
  the consumer (pattern: `SchemaRegistryValidateIT`).

## Task breakdown (one PR each)

1. **`manipulation-avro-path`** — module + parent pom + README: grammar, compiler, schema-context walk,
   RFC 6901 locator, `Match` API; unit tests: grammar (compile errors, escapes, deep scan, wildcard,
   index bounds), locator shape/bounds, walk over records/arrays/maps/unions/enums/bytes/decimals,
   1024-depth cap.
2. **`manipulation-avro-mask`** — module + pom + README: `AvroMask` plugin (config binding & startup
   validation, registry plumbing mirroring `SchemaRegistryValidate`, mask pass, coercion engine); unit
   tests: coercion matrix (int/long/float/double/bool/string/enum/decimal/bytes/fixed/null/union/
   subtree), overlap ordering, no-match identity, framing/registry/conformance failure mapping,
   `withBase64` exclusivity, config rejections.
3. **IT + docs** — `AvroMaskIT` (masked record produces & consumes through the proxy; unrelated member
   untouched); proxy-user-reference entry; developer-guide note (failure-message rule); ADR for the
   path/locator decision; final sweep; delete this plan in the closing PR.

## Acceptance criteria

- `$.card.number` masks a nested string; `$..cvv` masks every occurrence at any depth; `$.a[*].b` masks
  all array items and map values; `$` roots a whole-datum replacement.
- Matching nothing returns the member instance-identical (asserted); matching returns re-encoded bytes
  whose framing id is unchanged and which re-parse to a datum equal except at matched slots.
- Masked records are schema-valid (round-trip through the registry-compiled artifact); a mask whose
  `with` cannot coerce to the position type fails the member permanently naming path + expected type.
- `[-1]`, unknown `path`, both `with` and `withBase64`, empty `masks`, uncompilable path → startup
  failure naming the entry.
- IT proves end-to-end masking on produce; failure modes (unframed, bad id, non-conformant) map as for
  `SchemaRegistryValidate`.

## Open questions (deliberately deferred, not silently decided)

- Filters/predicates — demand-gated; if approved, CEL or a 9535 mini-language behind an internal interface;
  if regex ever appears, RE2/J (cf. #35).
- `compilerDefaults` step wiring, `AvroSchemaParser`-style path locators (#38), seeded tokenization,
  Apicurio/global-id framing beyond ccompat — follow-ups.
- Duplicate map keys along a locator path — documented ambiguity, not detected.
