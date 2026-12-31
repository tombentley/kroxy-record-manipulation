# Plan — Protobuf data masking (path selection for dynamic protobuf trees)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the head is `SchemaResolution → ReadProtobuf` (to be built; the `Deframe` name is gone with the fused head); `Reframe` references are slimmed; the shell/framing references read as the split plan's framing families (`confluent`, `header`).


**Status:** proposed 2026-12-21. Amends `2026-12-avro-masking.md` (module split: the grammar/locator core
is hoisted into a shared module; that plan's `manipulation-avro-path` becomes a binding). Amended by
ADRs 0024/0025 (2026-12-21): the shared core is specified and ADRed there —
`manipulation-path-core` is a first-class module; this plan's `manipulation-protobuf-path` is a *binding* of it.
Amended 2026-12-21 (owner ruling): zero-candidate artifact poisoning adopted family-wide (see Settled decisions).
Amended 2026-12-24: framing moves to the head — `Deframe` strips framing once and the payload carries the
schema identity (`dev/plans/2026-12-framing-pipeline.md`, ADR 0027). `ProtobufMask` never parses framing — not
even the `ProtobufFraming` described below; the varint preamble handling becomes the protobuf variant of the
head plus the `ConfluentProtobufCodec` shell, and masking consumes the tag-reused `DynamicMessage`.

**Goal.** A Proxy User masks selected parts of Confluent-framed Protobuf records in flight: the schema is a
serialized `FileDescriptorSet` loaded from the registry (the #31 machinery), the payload is parsed into a
`DynamicMessage`, and each configured *mask* — a binding `{path, with}` — replaces the values the path selects.
Worked example: `$.card.number` → `"0000-0000-0000-0000"`, `$..cvv` → `"000"`. The masked message is
re-encoded with the *same* `Descriptor`, so it stays schema-valid by construction.

Unlike generated POJO APIs (the recommended idiom for applications, where the type is known at compile
time), a proxy only knows the registry id at runtime — `DynamicMessage` is the correct tree. The walker is
built on the `MessageOrBuilder` reflection surface, so it would also work on generated messages; we ship
dynamic-only. The schema-registry case is settled Confluent practice: its own deserializer falls back to
`DynamicMessage` when no type is configured, and the serializer registers each referenced file under its own
subject, so a registered schema is a self-describing `FileDescriptorSet` (the primary file is index 0;
referenced files follow it).

**Non-goals.**

- No `google.protobuf.Any` unpacking — the referenced message lives under a *separate registry subject* the
  compiled `DescriptorPool` cannot see; Any positions are opaque (whole-Any replacement only).
- No Struct-aware dynamic traversal of `google.protobuf.Struct`/`Value` (follow-up). Other WKTs
  (Timestamp/Duration/wrappers) are traversed mechanically as ordinary messages — but they expose only
  their integer/message fields; string-typed WKT sugar (`"1h30m"`) is not coerced.
- No extension addressing in paths (extensions are preserved on the wire, not maskable), no group-only
  syntax (groups are traversed as nested messages), no field-number path segments in v1 (see locator).
- No proto2 `required`-field clearing — `with: null` on a required field is a permanent failure (the
  consumer's parse rejects a partial message).
- No determinism feature (seeded tokenization/HMAC) — later.
- No filters/slices/predicates in v1. The CEL `where:` predicate is the demand-gated follow-up; the `Match`
  API is designed with that seam from day one (below).
- Nothing for Avro/JSON — those paths are unchanged. `manipulation-path-core` is shared, internals move
  underneath them, behaviour is not.
- No FieldMask as a configuration syntax (below); no JSON-view masking; no wire-level masking without
  descriptors (both rejected — below).
- No Apicurio/Glue framing beyond Confluent ccompat; no `use.latest.version` reader-schema migration mode
  (we mask the writer's message, before Confluent's migration rules ever see it).

## Settled decisions (carried from the pre-plan analysis, 2026-12-21; amended by owner ruling 2026-12-21)

- **Zero candidates anywhere in the schema ⇒ the artifact is poisoned (owner ruling, 2026-12-21; adopted family-wide).**
  At the same boundary where the registry artifact is compiled and poison-cached (per `(schemaId, flavor)`), every
  configured selector is enumerated against the compiled descriptor graph — decidable for Tier-0 selectors: oneof
  and map fields are explicit finite disjunctions, the descriptor graph is finite even under recursion
  (visited-set walk), and candidates are **over-approximated, never under** (a truly-dead selector poisons; a
  possibly-dead one we fail to flag — benign direction; we never drop a syntactically present branch). **Zero
  candidates ⇒ the artifact is poisoned permanently** — first record fails permanently naming the entry and the
  schema id; every later record under that id fails identically; with a pinned schema, the check runs at startup.
  Record-level absence of an optional selected position is normal and passes (poisoning only fires when *no*
  record under this schema could ever match). Per-record no-match semantics unchanged (masking of absent data is
  a no-op); failure messages name entry + schema id, never values. The masking silent-no-match hazard (renamed
  or restructured field ⇒ mask silently stops) is closed by this, not by a second addressing dialect.

- **Selection engine: our own grammar**, the same RFC 9535-flavoured subset the Avro plan settles on.
  Rejected with reasons (shared with Avro): **Jayway/JMESPath/JSONata** (wrong tree, values-not-locations,
  dependency weight); **RFC 6901 alone** (locator, too weak as selector); script engines (sandboxing).
  **CEL** is re-examined below — the Avro rejection's dependency argument largely dissolves for protobuf,
  but it still has no address-of/location model, so it remains a predicate candidate, never the selector.
  **`google.protobuf.FieldMask`** is the PB-native "which fields" message (gRPC/AIP-134/157; dot-separated
  original field names; no wildcards, no repeated-index subscript — repeated allowed only as a terminal
  leaf — no map traversal in stock utilities; lowerCamel spelling in JSON; merge semantics for RPC
  updates): a useful idiom for paths-as-data, **not a selector** — reuse RFC 6901 instead.
- **Shared core, new binding.** `manipulation-path-core` — now specified in ADRs 0024/0025, which own
  the grammar, the compiler, deep-scan, wildcard, the RFC 6901 locator, the `Match` API and the 1024 depth cap
  (no protobuf/Avro imports, no registry deps). `manipulation-avro-path` and `manipulation-protobuf-path` are
  bindings: schema-context walk (Avro: `Schema`; Protobuf: `Descriptor`/`FieldDescriptor`), delivering the
  core's compiled program and `Match` (Protobuf-pinned: `position()` → `FieldDescriptor`). The Avro plan's
  module split is amended accordingly; `manipulation-protobuf-mask`'s dependency direction mirrors the Avro
  mask plugin. The binding lands after (or with) the core.
- **A format module, not plugin internals.** `manipulation-format-protobuf` implements `SchemaCompiler`
  (raw type `"PROTOBUF"`, `treeType() = TreeType.ProtobufDynamic.INSTANCE` — the schema model already
  anticipates this) producing `ProtobufSchemaParser`, a `PayloadParser<T>`: pass (a) allocation-free
  pre-flight wire walk (bounded declared items via `protobuf.maxDeclaredItems`, nesting depth cap, exact
  buffer consumption; static failure messages, never decoder text), pass (b) the materialising
  `DynamicMessage.parseFrom(descriptor, …, extensionRegistry)`. Non-conformance is `Problems`, never an
  exception. This mirrors `manipulation-format-avro-generic`; the SPI is format-agnostic — **zero SPI
  changes**, and `PayloadParser`/`SchemaCompiler` are untouched.
- **DynamicMessage only** in v1; no generated-class parse path.
- **Present-positions walk** (see presence model below) — matches Avro's parsed-tree semantics.
- **Rebuild, don't mutate** — messages are immutable; the walk collects matched (position, replacement)
  pairs bottom-up via `toBuilder()`. Untouched subtrees are shared by reference into rebuilt parents.
- **CEL: not v1, but cheaper than it was for Avro** (below); the `Match` seam is in from the start.
- **With: null clears the field** — a masking primitive Avro cannot offer (absence is always legal in
  protobuf; it is the default). Rejected only for proto2 `required`.
- **Confluent framing gets a protobuf variant** in the framing layer (below — re-baselined 2026-12-24 to the
  head + shell codec); the existing `ConfluentFraming` (magic + id + payload) is unchanged — JSON and Avro keep it.
- **Zero SPI changes.** New modules unfrozen; internal; READMEs per AGENTS.md from first commit.
  (The one SPI addition — `Payload.schemaKey()` — is the framing-pipeline plan's, not this plan's.)
- New modules: `manipulation-protobuf-path`, `manipulation-format-protobuf`,
  `manipulation-protobuf-mask` (the core is `manipulation-path-core`'s deliverable, specified in ADRs 0024/0025).
  `manipulation-framing-confluent` and the Avro modules are amended, not replaced.

## Framing (the one structural delta vs the Avro plan) — re-baselined 2026-12-24

Confluent's protobuf wire format is `0x00 | int32 id | varint[index-count, indexes…] | protobuf bytes`
(a single zero byte when indexes are `[0]`, the common case). Under the framing-pipeline redesign
(`dev/plans/2026-12-framing-pipeline.md`), **no plugin parses this**: the head `Deframe` handles the envelope —
its Confluent flavor splits off the framing header **and** the varint message-index preamble, resolves the
message `Descriptor` from the index path (first index → top-level message of the primary file; subsequent
indexes → nested — verify against Confluent's `toMessageName` semantics before freezing; task 3), and returns a
tree-backed payload tagged `(ConfluentProtobufCodec, id)`. The shell codec (`ConfluentProtobufCodec`, in
`manipulation-format-protobuf`; encode = `DynamicMessage.toByteArray` + re-wrap with the id and the **same
message-index preamble verbatim**) is what re-frames at `ApplyTo`'s boundary. The existing framing/registry
client/cache machinery (magic-byte read, `require`, id space, fetch coalescing, compile-at-fetch, poison
caching per (id, flavor), executor isolation, `treeType` pin) is reused by the head unchanged; the compiled
artifact is a `(DescriptorPool, Descriptor)` pair built from the registered `FileDescriptorSet` (topological
build over referenced files, like Confluent's `DynamicSchema`; a hostile FDSet must fail bounded at compile
time, on the executor — never on the record path). Raw type is `"PROTOBUF"` — the head token stays `framing: confluent` (the message-index preamble is part of
the Confluent family, not a separate framing; a separate `confluent-protobuf` token was rejected in the
framing-pipeline plan's D6 settle, 2026-12-24, and recorded in ADR 0027); the confinement of
`treeType` to one compiler per raw type holds as for Avro.

## Verified protobuf semantics the design leans on

Facts below were verified against protobuf-java 4.29.3 (hand-built descriptors, parse/re-encode round-trip);
they are load-bearing and should be re-asserted as unit-test fixtures (task 1):

- **Map fields appear as `List<DynamicMessage>` of MapEntry** via reflection (`isMapField() == true`), key =
  field 1, value = field 2 — never as `Map<K,V>`. The walker special-cases `isMapField()` and
  `getMessageType().getOptions().getMapEntry()`; map replacement builds entries and replaces the repeated
  field list.
- **Duplicate map keys are all preserved** by parse (repeated entries); re-encode keeps them; any
  last-wins behavior is a generated-code convenience our walker does not get or want.
- **Implicit-presence scalars with default values are not on the wire**; `hasField()` is false after parse
  even if a default was set explicitly pre-serialization.
- **Oneof members track presence even at defaults**; `setField` on one member **clears the siblings**.
- **Unknown fields survive parse → re-encode** (verified: appended field re-encoded). A name-based locator
  cannot address them — same class of limitation as Avro — but they are never dropped.
- **Proto3 open enums**: an unrecognized wire value round-trips; protobuf-java 4.x materialises a synthetic
  `UNKNOWN_ENUM_VALUE_<Type>_<n>` descriptor; `hasField` is true. A mask must not fabricate an
  `EnumValueDescriptor`; replacement is by declared symbol or by explicit integer.
- **Immutability**: `DynamicMessage` is immutable; rebuild via `toBuilder()` per matched level.
- **Byte-identical re-encode** holds in the simple round-trip (parse → `toByteArray` equals input); not
  contractual across versions — the no-match byte-splice property is the only identity guarantee.
- **The wire parser already caps nesting** (`CodedInputStream` recursion, default 100) — hostile nesting
  fails at parse, before the walker's 1024 cap can matter. A declared-items bound (`protobuf.maxDeclaredItems`)
  substitutes for the Avro artifact's budget guarantee; the toggle exists for trusted deployments only,
  default on.

## Presence model (the design rule)

Walk **present positions** only: `getAllFields()` for singular fields (which reports set-or-non-default
implicit scalars, set explicit `optional`, set message fields, set oneof members), plus every element of
repeated fields and every map entry. Consequences, all documented in the module READMEs and Javadoc:

- `$.nick` where `nick` is an implicit-presence string set to `""` matches nothing (it is not on the wire).
  Explicit `optional string nick` **does** match at `""`.
- A mask on an absent singular message position with a dict replacement does **not** add data — absent
  stays absent.
- Setting an implicit scalar mask to its position default re-encodes to a wire no-op (accepted, documented;
  it is the only coherent choice — absence is what the wire says).
- Repeated/map elements are present iff they exist; `[n]`/`['k']` subscripts address them.

## The locator (semi-constraint, kept)

RFC 6901 JSON Pointer — grammar, escaping, bounds (unbounded; `ValidationProblem` boundary truncation the
only bound) and the superset-of-RFC 6901 property are specified in ADRs 0024/0025. This plan records
only the protobuf-specific rules: Field → field name (field names match `[a-z][a-z0-9_]*`, so escaping is
needed only for string map keys); map key → escaped key (integer keys as canonical decimal, `bool` as
`true`/`false`, parsed position-typed by the walker); repeated item → index; oneof contributes no segment.
Segments are **discriminated by the schema position, not by the token**: `[n]` under a repeated field is an
index; `['k']` under a map with string keys is a key; bare `[123]`/`[true]` under an integer/bool-keyed map is
a key; bare `[123]` under a repeated field is an index. Under a map with integer keys, `['123']` is also an
integer key (the quotes carry no type) — one rule: subscripts are parsed against the position's key/index
type, always.

Unambiguous only where map keys are unique along the path (duplicates match **all** such entries;
protovalidate-style key discrimination is documented, not enforced). A `#<number>` segment syntax for
field-number paths is **reserved and rejected at compile time in this version** — it is the documented escape
hatch if name-based masks prove too fragile under renames (renames are wire-compatible in protobuf but break
name-based masks silently; numbers are protobuf's stable identity; protovalidate pairs both). The `#` reservation
and any future `#<number>` adoption is a family-wide decision for `manipulation-path-core`'s grammar, not this
binding's (see that plan's Open questions).

## Selector grammar (v1 — the core's table, unchanged)

The grammar is the one specified in ADRs 0024/0025 (RFC 9535 subset: `$`, `.name`, `['name']`, `*`,
`..name`, `..*`, `[n]`; whitespace insignificant; compile errors throw at startup, wrapped in
`PluginConfigurationException` naming the mask entry index). This binding adds one stricter rule: subscripts
are parsed against the position's key/index type (typed subscripts, above). Exclusions documented: filters,
slices, `[a,b]`, scripts, `#number` segments — v1 has no expression language; termination is structural
(tree walk, depth-capped at 1024 defensively; the wire parser caps nesting at 100).

## Replacement values (`with`) — YAML literal, coerced per position

`with` binds as a Jackson `JsonNode` (like `JsonPatchApplication`); `withBase64` is the mutually-exclusive sibling
for bytes. Coercion against the position type carried by the walk:

- integer → any int of matching width **and range** (`int32`…`uint64`); 64-bit-unsigned bounds validated
  via BigInteger (YAML `18446744073709551615` does not fit `long`); number → `float`/`double` (no narrowing);
- boolean → `bool`; string → `string`, or `enum` (declared symbol name, or an explicit integer — unknown
  numbers permitted for proto3 open enums, never fabricated `EnumValueDescriptor`s);
- string → `bytes` only via `withBase64` (protobuf has no fixed-length bytes type, so there is no Avro
  `fixed` size check); `withBase64` exclusivity and config rejection identical to the Avro plan;
- `null` → **clear the field** (`clearField`) for any singular position (any presence type); clearing an
  element/entry is expressed on the repeated/map position instead (`[n]`/`['k']` with `null`); proto2
  `required` positions reject `null`; `null` survives nowhere else (there is no null value);
- object → `message` recursively: object keys → field names (unknown keys are an error; **missing keys are
  absent — legal, no defaults invented**, the difference from Avro's record rule, since absence *is* the
  default; proto2 `required` positions still reject); object under a map position → map entries, keys
  formatted per the key type;
- array → repeated positions, elements recursively coerced; `object` under a map position is a map, not a
  message — position type decides, never key shape;
- oneof → declaration-order first-branch the value coerces to (the Avro union rule); the replacement must
  coerce to the *selected member's* type — coercion never switches oneof membership (`setField` clears
  siblings; switching silently would mask the wrong thing); no match → failure;
- WKTs: traversed as ordinary messages (`$.created.seconds`); no string sugar in v1;
- `Any` → whole-value replacement only, base64.

Coercion failure is a **permanent** step failure whose message names the locator and the expected type —
never values (locators carry field names and map keys only, the accepted residual). A whole subtree may be
replaced with a conforming YAML literal.

## Plugin behaviour (`ProtobufMask`, payload-scope, nested in `ApplyTo`)

Mirrors `AvroRedaction` under the framing-pipeline redesign: `Payload.Null` passes through reference-identical;
`Payload.Empty` fails closed; a framed record reaches the plugin **only through `Deframe`** (raw protobuf
bytes are a configuration error, fail closed); the deframed payload is tree-backed and tag-reused against the
artifact codec (one parse per member across the chain); the mask pass walks the `DynamicMessage`; unless
nothing matched, the member is written back with `context.write(carriedCodec, tree)` — `ConfluentProtobufCodec`
re-encodes (`toByteArray`) and re-frames with the same id and **same message-index preamble verbatim** on
`ApplyTo`'s boundary. **`ProtobufMask` never touches framing.**

- **No match → member returned reference-identical** (byte-splice property preserved; zero encode cost).
- Untouched sibling slots are never copied; matched slots rebuild on the owned `DynamicMessage.Builder`
  chain (parents rebuilt bottom-up by necessity; off-path subtree *objects* shared by reference).
- Frame absent → permanent; registry 5xx/unreachable → temporary; non-conformant payload → the member
  fails (never partially masked, never forwarded); conformance problems → `SchemaConformanceException`
  (static messages; never registry text); coercion failure → permanent; `null` on proto2 `required` →
  permanent; oneof member switch → coercion failure → permanent.
- `masks` apply in configured order; overlapping selections: last write wins (documented). Overlapping
  `null`-clears and replacements on the same position: same rule.
- Config v1: `service` (required), `treeType` (optional token pin, `protobuf-dynamic`; single-compiler-per-
  raw-type rule), `protobufMaxDecodedItems` (optional; fed to `formatLimits["protobuf.maxDeclaredItems"]`,
  enforced by the artifact), `masks` (required, non-empty list of `{path, with | withBase64}`). Step-level
  `compilerDefaults` are deliberately not in v1. Failure messages name paths and types from configuration,
  never payload values.

## Architecture and decisions

- **Layer split.** The grammar, compiler, locator, `Match` and the depth cap live in
  `manipulation-path-core` (ADRs 0024/0025); `manipulation-protobuf-path`: `Descriptor`-bound walk
  (field schemas by
  `FieldDescriptor`; repeated via `getRepeatedField`/`setRepeatedField` element-wise; maps as
  `List<MapEntry>` via the entry descriptor, rebuilt entry-by-entry; oneof via `getContainingOneof()` +
  presence; bytes via `ByteString`; unknown fields carried, never addressed). API:
  `forEachMatch(root, descriptor, Match)` where the core's `Match` exposes `locator()` (RFC 6901), `value()`,
  `position()` (binding-pinned: the `FieldDescriptor`), `replace(Object)`, and — from day one — the core's
  internal predicate seam (`PositionPredicate`, consulted before `replace`, never public API, never null in
  v1; the CEL follow-up binds it). Depth cap 1024 via the core guard (the wire parser caps at 100 first).
- The **plugin never sees registry content** beyond the compiled artifact — same posture as #31.
- **Dependency direction.** Plugin → registry/format modules (the shell codecs; framing itself is the head's —
  see the 2026-12-24 amendment); format → schema-model/spi only; protobuf-path → path-core + protobuf-java
  only; path-core → nothing.
- **Framing** is additive (the protobuf variant in `manipulation-framing-confluent` + head support, used by
  `Deframe` and the shell codec); `ConfluentFraming` unchanged — raw JSON and Avro unaffected.
- **Duplication accepted** (as Avro plan): ~~re-encode duplicates what a codec plan wants~~ — withdrawn by the
  2026-12-24 amendment: `context.write(carriedCodec, tree)` re-frames via the shell codec; no bespoke frame
  wrap in the plugin.
- **Typed subscripts.** The walker knows the position's key/index type at every subscript; `[n]` is an
  index only under repeated; `['k']`/`[k]` under maps parse `k` against the key type. This is stricter than
  RFC 9535 (which is stringly-typed) and stricter than RFC 6901 alone; both deviations are documented, and
  the two grammars stay supersets of RFC 6901's data model.
- **protovalidate precedent** (`buf.validate`): production-proven pairing of CEL predicates with a structured
  `FieldPath` (`field_number` + `field_name` + `field_type` + typed `subscript`: `index|bool_key|int_key|
  uint_key|string_key`). Two lessons adopted: field *numbers* are protobuf's stable identity
  (renames break name-based paths — the family renames-are-handled-by-artifact-build-poisoning rule plus
  `names-only` was ruled 2026-12-21; `#number` segments reserved, not adopted);
  and typed map subscripts (adopted in locator parsing, in locator-compatible RFC 6901 form). Their split —
  paths computed structurally during validation, consumed by reporting — is exactly our selector-vs-locator
  split. (The number+name pairing itself is not adopted: our paths are external to the schema, not rules
  attached to it.)
- **CEL, re-examined (the one open Avro rejection that flips).** The Avro rejection had four legs: (1) no
  address-of/location model — **unchanged, decisive**: CEL yields values, never slots; (2) adds protobuf,
  Guava — **flips**: protobuf-java is mandatory here, Guava ships with the registry client; the genuinely new
  deps are ANTLR, RE2/J, the cel artifacts; (3) predicates mapping onto Avro needs a value-mapping layer
  (Utf8, unions, logical types) — **flips**: cel-java types protobuf natively — `has()` presence, enums,
  bytes, int64 precision, `Timestamp`/`Duration`/`Any`/`Struct`, `filter`/`map`/`all`/`exists` over
  repeated/map, and **descriptor-checked compilation of the expression at startup** (a typo'd field name
  fails plugin configuration, not mid-traffic); (4) nothing removed — **unchanged**: the tree walk, the
  coercion engine and the re-encode remain ours; CEL is only ever the `where:` predicate behind the
  internal `Match` seam, never the selector. Termination and ReDoS-freedom are structural (declarative
  language, RE2 semantics). Verdict: not v1; the `where:` predicate is demand-gated with CEL as the named
  candidate on this format, unlike Avro.
- New modules → READMEs per AGENTS.md; `manipulation-framing-confluent` README updated for the head-side protobuf variant (per the 2026-12-24 amendment);
  docs proxy-user-reference gains a `ProtobufMask` entry; spi-compatibility.adoc records the `schemaKey()`
  addition (the framing-pipeline plan's) and no further SPI change;
  ADR for the protobuf path/locator decision (and the CEL deferral) in the closing PR.
- Kafka ITs: mock registry (`manipulation-it/.../MockRegistry`), produce Confluent-framed Protobuf, assert
  at the consumer (pattern: `SchemaRegistryValidateIT`).
- Failure messages follow the developer-guide rule: configuration-derived path + expected type only; locators
  carry field names/map keys (accepted residual, same as JSON/Avro); nothing payload-derived beyond that.

## Task breakdown (one PR each)

0. **~~Hoist `manipulation-path-core`~~ → landed as ADRs 0024/0025** (module, grammar, locator,
   `Match`, depth cap, ADRs for the path/locator decision). Not repeated here; this plan's task 2 rebases
   onto it.
1. **`manipulation-format-protobuf`** — module + pom + README: `ProtobufCompiler` (raw type `PROTOBUF`,
   `ProtobufDynamic`; FDSet → `DescriptorPool` topo-build; `protobuf.maxDeclaredItems` pre-flight walk on by
   default; static failure messages) and `ProtobufSchemaParser` artifact; unit tests: declared-items bomb,
   depth cap, trailing garbage, proto2 `required`, pool with references, compile bounded on hostile FDSet,
   unknown fields preserved.
2. **`manipulation-protobuf-path`** — module + pom + README: present-positions walk (message/repeated/map
   with int/bool/string/uint64 keys, duplicate map keys both matched, oneof, enum incl. unknown values,
   bytes, unknown fields preserved-but-unaddressable, WKT fields mechanical), typed subscripts, depth cap;
   the binding gains a **schema-enumeration mode** (a walk of the descriptor graph, not the datum, for the
   artifact-build zero-candidate check; poison handling shared with the registry compile cache); unit tests
   mirror every case in the verified-semantics list, plus artifact poisoning on a zero-candidate selector.
3. **`manipulation-framing-confluent` — head-side protobuf framing** — the Confluent flavor of `Deframe`
   (task 3 as re-baselined by the 2026-12-24 amendment): header parse, index-index `Descriptor` resolution
   (verify semantics against Confluent's `toMessageName` before freezing), **plus `ConfluentProtobufCodec`**
   in `manipulation-format-protobuf` (`{ id, messageIndexes (verbatim bytes) }` carried on the codec instance;
   encode = `toByteArray` + re-wrap); tests incl. malformed preamble, index out of range, multi-message FDSet.
4. **`manipulation-protobuf-mask`** — module + pom + README: `ProtobufMask` plugin (config binding & startup
   validation, registry plumbing mirroring `AvroRedaction`, mask pass, coercion engine incl. BigInteger uint64
   range, `null`-clears, proto2 required rejection, oneof no-switch); unit tests: coercion matrix
   (int/long/uint64/float/double/bool/string/enum-symbol/enum-number/bytes-base64/null-clear/subtree/map/
   repeated/oneof; no decimal case), overlap ordering, no-match identity, framing/registry/conformance failure
   mapping, `withBase64` exclusivity, config rejections.
5. **IT + docs** — `ProtobufMaskIT` (masked record produces & consumes through the proxy; unrelated member
   untouched; unknown-field bytes preserved end-to-end); proxy-user-reference entry; developer-guide
   failure-message note; the path/locator ADRs already filed as 0024/0025, not from this plan's
   closing PR — this plan's closing PR files only the protobuf-binding/CEL-deferral ADR; final sweep; delete
   this plan in the closing PR.

## Acceptance criteria

- `$.card.number` masks a nested string; `$..cvv` masks every occurrence at any depth; `$.tags[1]` masks a
  repeated element; `$.scores['k1']` masks a map value; `$.flags[true]` masks a bool-keyed map value; `$`
  roots a whole-message replacement; `with: null` on a singular field removes it from the wire;
  `$.meta` → `{owner: "***"}` replaces a whole subtree; a map value replaced via `{owner: "***"}` under a
  map position yields map entries, not a message.
- Matching nothing returns the member instance-identical (asserted); matching returns re-encoded bytes whose
  framing id **and message-index preamble** are unchanged and which re-parse to a datum equal except at
  matched slots.
- Masked records are schema-valid (round-trip through the registry-compiled artifact); a mask whose `with`
  cannot coerce to the position type fails the member permanently naming path + expected type; a mask that
  would clear a proto2 `required` field fails permanently; a mask whose coercion would switch oneof membership
  fails permanently.
- `[-1]`, `[1.5]`, `#42`, unknown `path`, both `with` and `withBase64`, empty `masks`, uncompilable path →
  startup failure naming the entry; `with: null` on proto2 `required` fails at mask time, naming path + type.
- A mask path absent anywhere in the schema poisons the artifact (first record permanent failure naming
  entry + schema id; later records under the same id fail identically; a different artifact is unaffected;
  a record lacking only an optional selected position passes).
- An unknown enum value present on the wire round-trips through a mask that does not touch it;
  `with: 7` replaces it by number; `with: "UNKNOWN_ENUM_VALUE_Color_7"` is rejected.
- IT proves end-to-end masking on produce; failure modes (unframed, bad id, non-conformant) map as for
  `AvroRedaction`/`SchemaRegistryValidate`.

## Open questions (deliberately deferred, not silently decided)

- **CEL `where:` predicate** — demand-gated; internal `Match` seam exists from task 2; if approved, CEL is
  the candidate on this format (native proto typing, descriptor-checked compilation, presence-correct,
  guaranteed termination); RE2/J only if `matches()` is enabled; never the selector.
- **Field-number segments** (`#42`) — ruled 2026-12-21: names only for this version of the family; `#n` stays
  reserved and compile-rejected (see ADR 0024 — the ruling and the recorded
  `name#42` assertion follow-up for tombstone-recreate, to be adopted only on proven need). Protobuf renames
  are wire-compatible and break name-based selectors — the masking silent-no-match hazard is closed by the
  family-wide artifact-build zero-candidate poisoning adopted 2026-12-21 (see Settled decisions), not by a
  second addressing dialect. The remaining silent gap
  (selector name matches a *different*, recycled field) is the documented `name#42` follow-up.
- **`#number` vs protovalidate-style structured `FieldPath` as the cross-boundary locator** (the future
  encryption header) — RFC 6901 names suffice in-config; a structured form is the safer carrier there;
  decide when the header exists.
- **Struct-aware traversal** (`$.payload.card.number` over `google.protobuf.Struct`) — demand-gated;
  mechanical to add in the walker; muddies the "one type of tree" story, deliberately.
- **Any-unpacking masks** — impossible with per-subject registration; would need cross-subject fetch +
  allowlist; demand-gated and likely rejected.
- **Editions explicit presence** (`features.field_presence = EXPLICIT`, proto editions 2023) — presence
  rules in this plan already treat "explicit" correctly; add editions test vectors to task 1/2's CI matrix.
- Reader-schema migration modes, Apicurio/Glue, seeded tokenization, `compilerDefaults` step wiring,
  number-by-number map keys for uint64 (currently canonical decimal — exact for all uint64 values; revisit
  only if `[-9223372036854775808]`-style confusion arises), determinism of re-encoded map order.

## Verified-semantics appendix (protobuf-java 4.29.3 probes)

Parse/rebuild round-trip confirmed: map fields as `List<MapEntry>` (never `Map`); duplicate map keys both
preserved; unknown fields re-encoded (size-accounted); implicit-default scalars absent on wire
(`hasField == false`); oneof presence tracked, `setField` clears siblings; proto3 unknown enum values
materialised as `UNKNOWN_ENUM_VALUE_<Type>_<n>` and round-tripped; parse → `toByteArray` byte-identical in
the simple case (not a contract); wire recursion cap 100 for hostile nesting; `DynamicMessage` only in the
full runtime (no lite). These become task-1/2 unit-test fixtures rather than conventions to trust.
