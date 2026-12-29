# Plan — Avro data masking (path selection for generic Avro trees)

**Status:** proposed 2026-12-21. Amended by ADRs 0024/0025 (2026-12-21): the grammar/locator/`Match`
core is factored out into `manipulation-path-core` (owned and ADRed there); `manipulation-avro-path` is the
Avro *binding* of it. The selector grammar table and locator rules live in ADR 0024, not here.
Amended 2026-12-21 (owner ruling): zero-candidate artifact poisoning adopted family-wide (see below).
Amended 2026-12-24: framing moves to the head — `Deframe` strips framing once and the payload carries the
schema identity (`dev/plans/2026-12-framing-pipeline.md`, ADR 0027). `AvroMask` never parses framing; the
tag-reused, deframed tree is its input; re-framing is the carried codec's job at `ApplyTo`'s boundary. The
plumbing bullets below are re-baselined accordingly.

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

- **Selection engine: our own grammar**, an RFC 9535-flavoured subset — specified, with the rejected alternatives
  (CEL, Jayway, JMESPath, JSONata, RFC 6901 alone, scripts), in ADR 0024. CEL remains a possible optional predicate backend later, behind the internal predicate seam (demand-gated).
- **Two new modules.** `manipulation-avro-path` (the Avro **binding**: schema-context walk over the compiled
  schema; depends on `manipulation-path-core`; no registry deps — reusable by `manipulation-format-avro-generic`
  for #38) and `manipulation-avro-mask` (the `AvroMask` plugin; depends on `manipulation-schema-registry`,
  `manipulation-format-avro-generic` (shell codecs), `manipulation-avro-path` — framing is the head's job, see the 2026-12-24 amendment).
- **Zero SPI changes** (the one addition — `Payload.schemaKey()` — is the framing-pipeline plan's, not this
  plan's). New plugin, new library; payload-scope steps are composed with existing `ApplyTo`/`Chain`. Both modules
  unfrozen; `manipulation-avro-path` is internal (not SPI-policy covered).
- **Zero candidates anywhere in the schema ⇒ the artifact is poisoned (owner ruling, 2026-12-21; adopted family-wide).** The
  no-match⇒reference-identical property must never hide a dead selector (typo'd path, field renamed or
  restructured by the producer) with PII flowing through. At the same boundary where the registry artifact is
  compiled and poison-cached (per `(schemaId, flavor)`), every configured selector is enumerated against the
  compiled schema — decidable for Tier-0 selectors: unions are explicit branch disjunctions, the type graph
  is finite even under recursion (visited-set walk), candidates are **over-approximated, never under** (a
  truly-dead selector poisons; a possibly-dead one we fail to flag — benign direction; we never drop a
  syntactically present branch). **Zero candidates ⇒ the artifact is poisoned permanently** — first record
  fails permanently naming the entry and the schema id; every later record under that id fails identically;
  with a pinned schema, the check runs at startup. Record-level absence of an optional selected position is
  normal and passes (the position exists in the schema — poisoning only fires when *no* record under this
  schema could ever match). Per-record no-match semantics are unchanged (masking of absent data is a no-op);
  this is a schema-level config-bug gate. Failure messages name entry + schema id, never values.
- **Masking is schema-preserving by construction** — replacements are coerced to the position's schema;
  the same schema re-encodes the tree. That is also why the "encryption-in-a-header" future works: the
  locator tells the decryption path where each ciphertext goes back.

## The locator (semi-constraint, kept)

Every match reports an **RFC 6901 JSON Pointer**. Locator semantics, escaping, bounds (unbounded inside the
core; 256 at the `ValidationProblem` boundary) and the selector-⊇-locator property are specified in
ADR 0024; this plan records only the Avro-specific decisions: Record field → field name; map key →
escaped key; array item → index; unions contribute no segment (Avro's tree carries no union wrapper). Duplicate
map keys along a locator path are an accepted, documented ambiguity (Avro permits duplicate wire keys; reader
last-wins). This is the same RFC 6901 shape the JSON artifacts use, reusable for #38.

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

Mirrors `SchemaRegistryValidate`'s plumbing, minus validate-only extras — amended 2026-12-24 for the head deframe:
`Payload.Null` passes through reference-identical (no inspection — tombstone/keyless, the presence-model default);
`Payload.Empty` fails closed; a framed record reaches the plugin **only through `Deframe`** (raw framed bytes are a
configuration error, fail closed); the deframed payload is tree-backed and tag-reused against the artifact codec
(one parse per member across the chain); the mask pass walks it; unless nothing matched, the member is written
back with `context.write(carriedCodec, tree)` — the carried shell codec (same family, same schema id, same
message-index analog where it exists) re-frames on `ApplyTo`'s boundary. **`AvroMask` never touches framing.**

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

- **Layer split (grammar in core, walk here).** The grammar, compiler, locator and `Match` live in
  `manipulation-path-core` (see ADR 0025); `manipulation-avro-path` adds the schema-context
  tree walk (record field schemas by name/index; array element via `getSchema().getElementType()`; map value
  schema from the enclosing context — maps carry no schema themselves; union branch via
  `GenericData.get().resolveUnion`; decimal via the schema's `LogicalType`). The walk consumes the compiled
  program from the core and delivers the core's `Match` (Avro-pinned: `position()` → `Schema`). API:
  `forEachMatch(root, schema, Match)`; the core guard enforces the 1024 depth cap. No Avro-container mutation
  helpers beyond `Record.put`/`List.set`/`Map.put`/`EnumSymbol` construction — the walker never encodes.
- The **plugin never sees registry content** beyond the compiled artifact — same posture as #31.
- **Dependency direction.** Plugin depends on the registry modules and the shell codecs in
  `manipulation-format-avro-generic` (framing itself is the head's; see the 2026-12-24 amendment); the Avro
  binding depends on `manipulation-path-core` + Avro only. `format-avro-generic` does **not** depend on either
  new module yet (that is #38's PR).
- **Duplication accepted:** ~~the encode path duplicates ~30 lines of what the codec plan wants~~ — withdrawn by
  the 2026-12-24 amendment: `context.write(carriedCodec, tree)` re-frames via the shell codec; no bespoke frame
  wrap in the plugin.
- New modules → READMEs per AGENTS.md; `docs` proxy-user-reference gains an `AvroMask` entry;
  spi-compatibility.adoc records "no SPI change".
- Kafka ITs: mock registry (`manipulation-it/.../MockRegistry`), produce Confluent-framed Avro, assert at
  the consumer (pattern: `SchemaRegistryValidateIT`).

## Task breakdown (one PR each)

1. **`manipulation-avro-path`** — module + parent pom + README (the Avro **binding**): schema-context walk
   over records/arrays/maps/unions/enums/bytes/decimals, delivering the core's compiled program and `Match`
   (`position()` → `Schema`); locator shape assertions (escaping is core's — tested there); 1024-depth cap
   via the core guard. Grammar/compiler/locator unit tests live in `manipulation-path-core`
   (see ADR 0025). Amended 2026-12-24 (owner request): the **schema-enumeration mode** is pulled forward
   from task 2 into this module here — `hasCandidates`, a visited-set walk of the type graph that
   over-approximates, never under (the engine for the artifact-build zero-candidate check; the poison
   policy stays with the plugin in task 2). The same change makes the core's `Match.value()` /
   `Match.replace()` explicitly `@Nullable`: Avro's null value is the Java `null` (a nullable slot holding
   null is still a position), while JSON delivers a null node and rejects Java-null `replace` — same
   semantic rule, format-pinned representations.
2. **`manipulation-avro-mask`** — module + pom + README: `AvroMask` plugin (config binding & startup
   validation, registry plumbing mirroring `SchemaRegistryValidate`, mask pass, coercion engine); the plugin
   consumes the binding's **schema-enumeration mode** (`hasCandidates`, landed with task 1: a walk of the
   type graph, not the datum) for the artifact-build zero-candidate check, with poison handling shared with
   the registry compile cache; unit
   tests: coercion matrix (int/long/float/double/bool/string/enum/decimal/bytes/fixed/null/union/
   subtree), overlap ordering, no-match identity, artifact poisoning on zero-candidate selector (a path absent
   from the schema fails the first record permanently naming entry + schema id; a record lacking only an
   optional selected position passes), framing/registry/conformance failure mapping,
   `withBase64` exclusivity, config rejections.
3. **IT + docs** — `AvroMaskIT` (masked record produces & consumes through the proxy; unrelated member
   untouched); proxy-user-reference entry; developer-guide note (failure-message rule); the path/locator
   ADRs (0024, 0025) are already filed; not this plan's closing PR; final sweep; delete this
   plan in the closing PR.

## Acceptance criteria

- `$.card.number` masks a nested string; `$..cvv` masks every occurrence at any depth; `$.a[*].b` masks
  all array items and map values; `$` roots a whole-datum replacement.
- Matching nothing returns the member instance-identical (asserted); matching returns re-encoded bytes
  whose framing id is unchanged and which re-parse to a datum equal except at matched slots.
- Masked records are schema-valid (round-trip through the registry-compiled artifact); a mask whose
  `with` cannot coerce to the position type fails the member permanently naming path + expected type.
- `[-1]`, unknown `path`, both `with` and `withBase64`, empty `masks`, uncompilable path → startup
  failure naming the entry; a mask path absent anywhere in the schema poisons the artifact (first record
  permanent failure naming entry + schema id; later records under the same id fail identically; a different
  artifact is unaffected; a record lacking only an optional selected position passes).
- IT proves end-to-end masking on produce; failure modes (unframed, bad id, non-conformant) map as for
  `SchemaRegistryValidate`.

## Open questions (deliberately deferred, not silently decided)

- Filters/predicates — demand-gated; if approved, CEL or a 9535 mini-language behind an internal interface;
  if regex ever appears, RE2/J (cf. #35).
- `compilerDefaults` step wiring, `AvroSchemaParser`-style path locators (#38), seeded tokenization,
  Apicurio/global-id framing beyond ccompat — follow-ups.
- Duplicate map keys along a locator path — documented ambiguity, not detected.
