# Plan — Protobuf read/write (DynamicMessage, Avro-generic parity)

> **Corrects 2026-12-protobuf-masking.md's premise:** registry-served `PROTOBUF` schemas are the
> `.proto` **text**, never a serialized `FileDescriptorSet` — protobuf-java cannot parse `.proto` text,
> which is where the parser dependency comes from (D1/D2). The masking plan and
> `2026-12-domain-validation-protobuf.md` are amended in this plan's closing PR.

**Status:** proposed 2026-12-31. Absorbs `2026-12-protobuf-masking.md` task 1 (owner ruling, 2026-12-31) —
this plan owns the whole protobuf *read/write* plane; the masking plan keeps the path binding, the
coercion engine and the `ProtobufMask` plugin, and consumes this plane. The read/write steps themselves own
no requirement IDs (same state as `ReadAvro`/`WriteAvro`); no SPI change is expected (D10).

**Goal.** A Proxy User runs Confluent-framed (magic byte, not `framing: header`) Protobuf members through
a payload pipeline: `SchemaResolution → ReadProtobuf → … → WriteProtobuf`. The schema is the `.proto` text
from the registry; the member parses into a `DynamicMessage` (no generated classes); the tree is carried
codec-tagged like Avro's; the boundary re-encodes with the same schema id and the same message-index
preamble verbatim. Worked example — the pipeline that validates and masks an `Order` record, minus the
mask (which lands with the masking plan):

```yaml
- plugin: SchemaResolution
  config: { framing: confluent, service: registry }
- plugin: ReadProtobuf            # parses preamble + message, bounded
- plugin: SchemaValidation        # tree check via the artifact (treeType: protobuf-dynamic)
- plugin: WriteProtobuf           # re-tags; encodes once at the boundary
```

**Non-goals.** No path evaluation, masking or domain validation here (those land with
`2026-12-protobuf-masking.md` / `2026-12-domain-validation-protobuf.md`, on top of this plane; see
*Path-evaluation compatibility*). No protobuf-JSON transcoding. No `framing: header` for PROTOBUF members.
No `google/type/*` well-known types (`Money`, `DateTime`, …) and no non-WKT imports (references) — see
Open questions. No generated-class parse path (`ProtobufCompiled` tree type stays reserved). No changes to
Avro/JSON behaviour. No `Reframe` for protobuf members. No determinism guarantees for re-encoded bytes of
edited members.

## Settled decisions

**D1. Parser: Square Wire (`com.squareup.wire:wire-schema-jvm`, 7.2.2, Apache-2.0), behind our own facade.**
The user's "Java library (well, kotlin) by Line" does not exist — no LINE-authored artifact does this
(verified on Maven Central, 2026-12-31). What the user was almost certainly remembering is **Square Wire**:
it is a Kotlin `.proto` parser written for exactly this use, and Confluent's own protobuf provider
(`kafka-protobuf-provider` 7.9.0) is built on it (`wire-schema-jvm`, using `internal.parser.ProtoParser` and
`internal.SchemaEncoder`). It is pure JVM — no native binaries, no `protoc` at runtime. Rejected:
`com.github.os72:protoc-jar` (extracts and execs native `protoc` inside the proxy — hostile-code execution
surface we do not want; ruling 2026-12-31); hand-rolling a `.proto` parser (months of protobuf edge cases —
rejected); requiring serialized `FileDescriptorSet` from the registry (no mainstream registry serves that;
both Confluent and Apicurio serve text; rejected). Wire's parser lives partly in `internal.*` packages with
no stability guarantee: all Wire use is isolated behind one facade (`ProtoTextCompile`) with round-trip
golden tests (parse → FDProto → `FileDescriptor.buildFrom`, compared against a `protoc`-produced FDSet),
the version is pinned in `dependencyManagement`, and kotlinpoet/javapoet (codegen-only transitives) are
excluded if the tree compiles without them.

**D2. Registry-served `PROTOBUF` = `.proto` text; WKTs bundled, other imports rejected.** Verified against
Confluent's provider source (v7.9.0) and docs, 2026-12-31: the `schema` field is the `.proto` file text;
imports resolve (a) from Confluent's built-in `KNOWN_DEPENDENCIES` (the `google/protobuf/*` WKTs — bundled
compile-time in Confluent by converting protobuf-java's bundled descriptors to `ProtoFileElement`s), (b) from
schema *references* fetched at deserialize time for third-party imports. Our position: compilers do no I/O
(NFR-SEC-01) and our registry client fetches nothing beyond the schema id (Avro rejects references as
content failures) — so **v1 bundles the `google/protobuf/*` WKTs as embedded `.proto` text resources**
(compiled into an in-memory `okio.FileSystem` at fetch time; never read from disk; Apache/BSD headers
retained) and **any other import fails compilation naming the import path** (a content failure; negative-
cached per `(id, flavor)` as usual). This is the Avro references stance applied to protobuf. Non-WKT
references are deferred (Q1) — real multi-file proto estates need them, but that is a registry-client
feature (recursive fetch, cycle protection, depth cap), deliberately not in this plan.

**D3. `framing: header` + PROTOBUF is rejected in v1.** The header family carries the identity out-of-band
and the member bytes bare; for Avro the bytes are unambiguous, but a protobuf member needs a *message
selection* inside the file (Confluent's varint message-index preamble) and there is no defined encoding for
it to ride in a header we invented. So: a PROTOBUF entry seen under `framing: header` fails permanently at
read time with a message naming `framing: confluent` as the supported family (fail closed, like "no framing
shell for raw schema type" today); the `FramingSupport` switch gains the PROTOBUF row likewise. Rejected:
defining header+preamble as a new family encoding (bespoke spec, no user demand, two payload shapes; Q4).

**D4. The preamble is stripped by `SchemaResolution` (the head), not by any reader or plugin.** This is what
the masking plan's 2026-12-24 amendment already implies and this plan confirms under the built pipeline: the
head reads the fixed `magic + int32 id` synchronously, fetches the entry, and then — *knowing the raw type* —
for `PROTOBUF` additionally parses the varint message-index preamble from byte 5 (bounded: varint count/index
encoding, at most 100 indexes, at most 1024 preamble bytes, varints ≤ 10 bytes each) and strips it;
`payloadBytes` is then exactly the protobuf message bytes, satisfying the `SchemaTagged` contract ("the bytes
a format parser should see"). AVRO/JSON paths are untouched (`prefix = 5`). The preamble's *content* (which
message) is recovered by `ReadProtobuf` from the `memberBytes − payloadBytes` prefix difference — the same
trick `ReadAvro` uses — so **no SPI change**: `SchemaTagged` carries no indexes (D10). A malformed preamble
is a permanent failure at the head. A framed PROTOBUF member carrying `0x00` (count 0 ⇒ indexes `[0]`, the
common case, per Confluent's `MessageIndexes` encoding) and one carrying the explicit `01 00` are both
accepted (Q8).

**D5. `DynamicMessage` only.** The artifact is a `(DescriptorPool, FileDescriptor primary)` pair built
topo-ordered at fetch time (`FileDescriptor.buildFrom` chain, WKTs first); messages are
`com.google.protobuf.DynamicMessage` built/parsed against it. No generated classes; `TreeType.ProtobufDynamic.INSTANCE`
(already in the SPI) carries the token `protobuf-dynamic`; raw type token is `PROTOBUF` (matched
case-insensitively, matching the mock registry and the masking plan's config examples). The artifact exposes
its `Descriptor`s for its consumers (ITs; the future path binding, see *Path-evaluation compatibility*).

**D6. One wire encoding in v1: protobuf binary.** No `encoding: json` (protobuf-java-util `JsonFormat`
semantics — map entries, 64-bit-as-strings, enum names — are a separate, lossy surface; demand-gated, Q6).
`ReadProtobuf`/`WriteProtobuf` accept no `encoding` knob in v1; adding `encoding: protobuf|json` later is a
compatible additive change if we want config symmetry with the Avro sisters. Wire encoding is a reader concern
(ADR 0029 D-style): the framing family, not the resolver, fixes it.

**D7. Two-pass bounded read, the Avro shape, honestly renamed.** Pass (a) is an allocation-free wire walk
(recursive descent over `CodedInputStream` positions): it validates tag/wire-type coherence against the
message descriptor (unknown fields skipped by wire type), caps nesting at 100 (matching protobuf-java's own
`CodedInputStream` recursion limit), counts **element occurrences** of repeated/map fields against
`protobuf.maxDeclaredItems` (default 1 000 000, `0` disables; fed via `formatLimitKeys()`), and requires the
cursor to land exactly on the end of the buffer — **this is what closes protobuf's trailing-garbage hole**
(`DynamicMessage.parseFrom` silently folds trailing bytes into unknown fields instead of failing).
Protobuf has no declared item counts on the wire; the bound counts occurrences, which substitutes for the
Avro artifact's budget guarantee — the name stays `protobuf.maxDeclaredItems` so the masking plan's config
examples survive. Pass (b) is `DynamicMessage.parseFrom(descriptor, bytes, EXTENSION_REGISTRY)` with an
empty extension registry (extension fields surface as unknown fields; preserved, never addressed), followed
by an `isInitialized()` check: a proto2 message missing a `required` field fails permanently as a
conformance failure (static message; we never name the field). Non-conformance at either pass is
`Problems`, never exceptions reaching the record path.

**D8. Compilation is bounded and hostile-input-safe, at fetch time only.** WKTs are trusted (built from
protobuf-java's own descriptors). The hostile surface is the registry's `.proto` text: input size cap (8 MiB
of schema text — far above any real schema), Wire's parser + `FileDescriptor.buildFrom` validation
(recursion/nesting and descriptor validation failures are content failures), referenced-file count cap
(64), FDSet build on the fetch executor, never on the record path. Compile failure is a content failure —
permanent, per-flavor negative-cached, naming the id and (for import failures) the import path — same as
Avro.

**D9. Shells.** Two codecs: `ProtobufCodec` (bare protobuf binary; unframed members and the configured-schema
case) and `ConfluentProtobufCodec` (`magic + int32 id + preamble verbatim + message bytes`; implements
`PayloadCodec<DynamicMessage>`; for in-band framing `framing() == null`, re-framing rides the bytes — the
`Framing` descriptor is out-of-band-only, and stays null for protobuf-in-confluent). No `HeaderProtobufCodec`
(D3). Shells are constructed per member in the reader (no LRU — the preamble is per member; construction is a
two-field wrapper). Encode = `DynamicMessage.toByteArray` + re-wrap with carried id and the **same preamble
verbatim**; an unedited member never reaches the encoder (boundary memcmp keep). No determinism promise for
edited members (field order on re-encode is protobuf-java's, not contractual).

**D10. Zero SPI changes.** `SchemaResolution` computes the PROTOBUF prefix after the fetch (it is raw-type-
dependent); the reader recovers the preamble verbatim bytes via the prefix difference and builds the shell
inside the format module — nothing in `manipulation-spi` moves. If a later need appears (e.g. the path
binding wanting the preamble without recomputation), an additive `SchemaTagged` accessor may be ADRed then —
not now.

**D11. `SchemaValidation` works unchanged; no steps changes.** The artifact implements
`PayloadValidatingParser<DynamicMessage>` with a recursive structural re-validation (field types, proto2
`required` presence) — cheap on an already-typed tree, and the correct backstop for a third-party-mutated
tree. `treeType: protobuf-dynamic` pins the flavor per the existing contract. `Reframe` + protobuf is
rejected permanently (needs preamble plumbing from the carried shell; no demand; Q7).

**D12. Sealed module, honest duplication.** `manipulation-format-protobuf` depends on `manipulation-spi` and
`manipulation-registry-confluent` (shell/ framing types) only; plugins never see registry internals; the
artifact is format-private except the entry's `compiledAs(ProtobufSchemaParser.class, TreeType.ProtobufDynamic.INSTANCE)`
contract. `manipulation-framing-*` gains nothing; the `SchemaResolution` change is confined to its raw-type
switch. Wire, protobuf-java and (transitively) Kotlin appear **only** in this module and the demo rig.

**Path-evaluation compatibility** (the user's constraint — the path work lands later on top of this):
- The tree is `DynamicMessage` tagged `(ConfluentProtobufCodec|ProtobufCodec, id)` in `Payload.Tree` — the
  exact shape the path binding's walk and `Match.position()` (pinned to `FieldDescriptor`) expect, mirroring
  Avro's `GenericRecord` + `Match.position() → Schema`.
- The artifact exposes the compiled `Descriptor`/`DescriptorPool` package-visibly-plus-accessors for its own
  consumers (the binding will live in `manipulation-protobuf-path`, a sibling binding of `manipulation-path-core`
  with dependency direction `path-core + protobuf-java + this artifact only` — same pattern as the masking
  plan's split; this module gains no dependency on the path modules).
- Config names are reused, not reinvented: `protobufMaxDecodedItems` on `ReadProtobuf` mirrors
  `avroMaxDecodedItems`, and `protobuf.maxDeclaredItems` is the format-limit key — the masking plan's config
  examples stay valid.
- `payloadBytes` is parser-ready protobuf message bytes (D4), so the masking plan's "present-positions walk"
  and the artifact-build zero-candidate enumeration run against a tree whose descriptor identity is carried on
  the artifact — no re-resolution of message selection anywhere in the operating layer.
- Unknown fields ride the tree, opaque, never addressable by paths (as already specified in the masking plan);
  open enums materialise as `UNKNOWN_ENUM_VALUE_*` synthetics — both behaviours are this plane's, paths see
  them as-is.
- The masking plan's task 1 becomes *this plan's tasks 1–6*; nothing in the masking plan's task 2+ changes.

## Verified semantics the design leans on (2026-12-31, against Confluent v7.9.0 + protobuf-java 4.33.0)

Registry and framing, verified from source and docs:

- The Confluent REST `schema` for `PROTOBUF` is the `.proto` **text**; resolution of types happens
  client-side; references (`name, subject, version`) are fetched recursively by the serializer. Apicurio
  serves text likewise. There is no mainstream serialized-FDSet registration.
- Confluent wire framing for protobuf: `0x00 ‖ int32 id ‖ MessageIndexes.toByteArray() ‖ message` where the
  indexes for `[0]` encode as a single `0x00` (count==0 sentinel), everything else is varint count + varint
  indexes. The reader accepts `count==0 ⇒ [0]` and explicit counts alike.
- Message indexes enumerate **message-type declarations only** (enums/extensions never consume an index), in
  source order, recursively for nested messages (`getMessageAtIndex`/`toMessageIndexes` iterate
  `instanceof MessageElement`; map-entry synthetics do not exist at declaration level). A hand-built
  `DescriptorPool` reproduces this walk exactly; index out of range ⇒ permanent failure.
- Confluent's provider ships the WKTs as `ProtoFileElement`s converted from protobuf-java's generated
  descriptors — our resource-bundling (D2) is the text-source equivalent.
- `dynamic-message` is served by `DynamicMessage.parseFrom` in their deserializer; unknown enum values
  survive round-trip (modulo materialised synthetics); unknown fields survive; proto3 scalar defaults are not
  on the wire; oneof membership tracks presence; an explicit `optional` at default **is** on the wire.
- protobuf-java default recursion limit is 100; `DynamicMessage` only exists in the full runtime (no lite);
  parse is not exact-consumption (trailing garbage folds into unknown fields) — hence D7's exact-end walk.
- `protobufMaxDecodedItems` semantics must be verified in tests against packed/unpacked repeated,
  map entries, groups and unknown fields (the walk handles all three by wire type).

All of these become unit-test fixtures in tasks 2–5, not conventions to trust.

## Architecture and decisions

- **New module** `manipulation-format-protobuf` (under `manipulation-plugins/`, one of the aggregator
  children; README per AGENTS.md from first commit; format README skeleton). Contents:
  `ProtoTextCompile` (Wire facade) → `wkt/` embedded resources → `ProtobufSchemaCompiler` (`@Plugin`,
  `rawSchemaType "PROTOBUF"`, `treeType ProtobufDynamic`, `formatLimitKeys {protobuf.maxDeclaredItems}`) →
  `ProtobufSchemaParser` (artifact: `PayloadParser<DynamicMessage>` + `PayloadValidatingParser<DynamicMessage>`;
  two-pass read; `descriptorFor(int[])`, `rootDescriptor()`, `pool()` accessors for consumers) →
  `ProtobufCodec`, `ConfluentProtobufCodec`, `CarriedProtobuf` (the CarriedAvro mirror: identity triple
  coherence, flavor selection, admissibility gate) → `ReadProtobuf`, `WriteProtobuf` (plugin type names per
  ADR 0031 convention) → config classes. Dependency direction: spi + registry-confluent only; no path modules;
  Wire pinned here.
- **`manipulation-frame` (`SchemaResolution`)** gains the raw-type-aware PROTOBUF prefix split (D4) and the
  header+PROTOBUF permanent failure (D3); `FramingSupport` gains `RAW_PROTOBUF` + the rejection row.
  `Reframe` rejects protobuf members permanently (Q7). `ConfluentFraming` itself is unchanged.
- **Dependency direction.** frame → format-protobuf (as it already depends on format-avro-generic);
  format-protobuf → spi, registry-confluent, wire (pinned), protobuf-java (pinned, aligning with the 4.33.0
  already on the demo classpath via `dev.cel`); nothing depends on format-protobuf except the demo rig and
  the ITs. ITs (`manipulation-it`) gain PROTOBUF against the mock registry.
- **No I/O in the compiler** (NFR-SEC-01): WKTs come from resources bundled in the module's own jar (read
  once per compile from the classloader, or pre-parsed statics — implementor's choice, note in README); the
  in-memory `okio.FileSystem` is a private map, never a disk filesystem; the Wire `SchemaLoader` runs against
  that map with roots = primary + WKT paths.
- **Failure semantics unchanged.** Permanent (framing absent/malformed, unknown id, preamble malformed,
  non-conformance, missing-required, missing read step, incoherent carried entry) vs temporary (registry
  5xx/unreachable) — identical mapping to the Avro path; static messages; never schema text, never payload
  bytes in messages; locator-free (these steps carry no paths).
- **Config v1**: `ReadProtobuf{ protobufMaxDecodedItems? }` (default 1 000 000, `0` disables);
  `WriteProtobuf{}` (no knobs). Both reject Avro/JSON members permanently naming the raw type. The
  `treeType` pin on `SchemaValidation` (`protobuf-dynamic`) documented in the read/write docs page.
- **ITs**: `ProtobufReadWriteIT` (round trip byte-identical under no edits; validation failure ⇒
  produce-side rejection per `onError: respond`; unknown id ⇒ permanent; unknown enum value round-trips;
  proto2-required-missing payload rejected; reference-import schema fails permanently and is negatively
  cached; `treeType: protobuf-dynamic` end to end). Mock registry registers a real `.proto` (not the
  existing placeholder `syntax = "proto3";`).
- **Docs**: new `ref-plugin-protobuf-read-write` (or split pages) + `ref-packaging`/`con-what-this-guide-is`
  touch-ups; `manipulation-docs/spi-compatibility.adoc` — no additions expected (verify; if D10 holds, docs
  record "no SPI change"). Closing PR files **one ADR**: the Wire dependency + facade isolation
  (superseding-nothing, D1/D2 recorded), and amends the masking/validation plans in place.
- **Plan deletion**: this plan is deleted in its closing PR.

## Task breakdown (one PR each)

1. **Scaffold** — pin `wire-schema-jvm` 7.2.2 (+ kotlin-stdlib exclusion check) in `dependencyManagement`;
   module `manipulation-format-protobuf` (pom, README, `package-info.java` set with spotbugs nullness),
   wired into the aggregator; no code beyond a placeholder test. ITs: none yet.
2. **`ProtoTextCompile` + WKTs + pool build** — facade (parse → FDProto bytes → topo `buildFrom` chain →
   `DescriptorPool`); embedded WKT `.proto` resources (the `google/protobuf/*` set protobuf-java bundles;
   headers retained); in-memory `okio.FileSystem`; bounded input; unknown-import content failure naming the
   path; unit tests: descriptor round-trip vs protoc goldens (protoc allowed in the *build*, never at
   runtime), editions 2023 fixture, map-field FDProtos, recursion-hostile input, >64-file reference set,
   8 MiB+ document, import of non-bundled file.
3. **`ProtobufSchemaParser` artifact** — pass (a) wire walk (tag/wire-type coherence, depth 100,
   element-occurrence budget `protobuf.maxDeclaredItems`, exact-end), pass (b) bounded `parseFrom` +
   `isInitialized()` check; `Problems` not exceptions; `PayloadValidatingParser` recursive re-validation;
   unit tests: every D7 case, unknown fields, duplicate map keys, open enums (incl. unknown value),
   proto2 `required` missing ⇒ problem, UTF-8 strings, packed/unpacked repeated, groups, zeros
   (`0x00` preamble — descriptor context), truncated/oversized preamble inputs fed by task 5.
4. **Framing split in `manipulation-frame`** — raw-type-aware PROTOBUF prefix in `SchemaResolution`
   (parse/strip preamble bounded; header+PROTOBUF permanent failure); `FramingSupport.RAW_PROTOBUF`;
   `Reframe` rejection; unit tests incl. malformed preamble and the AVRO/JSON unchanged paths
   (existing tests must stay green untouched).
5. **`ReadProtobuf` + `WriteProtobuf` + codecs** — shells (`ProtobufCodec`, `ConfluentProtobufCodec`),
   `CarriedProtobuf`, config classes, carried-entry coherence, byte-splice preservation, preamble verbatim
   re-emit; unit tests mirror the `ReadAvro`/`WriteAvro` matrix plus: prefix-difference preamble recovery,
   indexes `[0]` vs explicit `01 00`, index-out-of-range, multi-message FDSet (preamble selects `B` in
   `file { A B }`), nested message selection, `encoding` absence, `protobufMaxDecodedItems=0`, unedited
   member re-emits byte-identical via the boundary, edited member re-encodes schema-valid.
6. **ITs + docs + ADRs** — `ProtobufReadWriteIT`; `MockRegistry` protobuf registration of a real schema;
   docs page(s); one ADR (Wire + facade); amend `2026-12-protobuf-masking.md` (premise note → this plan;
   task 1 → superseded; D7 wording already consistent) and
   `2026-12-domain-validation-protobuf.md` ("the protobuf reader does not exist yet" → this plan);
   final sweep; delete this plan in the closing PR.

## Acceptance criteria

- A Confluent-framed PROTOBUF member (`0x00 ‖ id ‖ 0x00 ‖ bytes` for the common single-message case, and
  an explicit multi-index preamble for a nested message) round-trips through
  `SchemaResolution → ReadProtobuf → SchemaValidation → WriteProtobuf` byte-identically on an unedited member.
- A non-conformant member (truncated, bad wire-type-for-field, trailing garbage, budget exceeded, proto2
  required missing) fails permanently; produce-side with `onError: respond` yields `INVALID_RECORD` carrying
  code + static message only (asserted with hostile payloads).
- Unknown id ⇒ permanent; registry 5xx ⇒ temporary; reference-import schema (non-WKT) fails permanently at
  first fetch and is negative-cached (second record fails without an HTTP call); WKT-importing schema
  compiles and works.
- Unknown enum value survives a round trip; an edit elsewhere leaves it intact; an open-enum position can be
  selected later by number or symbol (path plan's concern, but the tree must carry it).
- `treeType: protobuf-dynamic` validation passes/fails per the tree check; an entry with two flavors fails
  without the pin naming both (existing `SchemaValidation` contract, asserted by IT).
- Wire's classes appear in `manipulation-format-protobuf` only; `manipulation-spi` is byte-identical
  (japicmp clean); Avro/JSON ITs untouched and green.

## Open questions (deliberately deferred, not silently decided)

- **Q1. Non-WKT schema references.** The real gap for multi-file proto estates: a registry-client feature
  (fetch reference by subject+version, recursive, cycle-protected, depth-capped, compile closure at fetch) +
  an ADR. Until then, imports outside `google/protobuf/*` fail permanently naming the import path. Decide on
  observed demand, not before.
- **Q2. `google/type/*` WKTs** (`Money`, `DateTime`, `Date`, `LatLng`, `Decimal`…) — needs
  `com.google.api:proto-google-common-protos` on the compile classpath and a second embedded resource set.
  Mechanical; demand-gated with Q1 (they travel through the same references mechanism in real estates).
- **Q3. Protobuf JSON.** `encoding: json` in both steps (binary↔JSON migration; `JsonFormat` with
  `ignoringUnknownFields` etc.) — rejected for v1; additive later; would pull protobuf-java-util in.
- **Q4. `framing: header` for PROTOBUF** (D3). If Apicurio-ccompat deployments materialise demand, the
  coherent shape is a *defined* preamble-in-member encoding (or an Apicurio family module, not the
  `header` family) — its own plan, not a quiet extension of this one.
- **Q5. Pass (a) cost.** The occurrence-counting walk doubles parse work. Alternative: drop `maxDeclaredItems`
  enforcement, rely on depth cap 100 + record-size bounds (protobuf cannot amplify like Avro's
  declared-items bomb — every output byte derives from input bytes). Recommendation: keep the walk (it is
  also the exact-end/trailing-garbage check — without it pass (b) is unsound); revisit only with profiles.
- **Q6. Wire API stability.** `ProtoParser`/`SchemaEncoder` are `internal.*` — no stability promise across
  Wire majors. Mitigations in D1 (facade, pin, goldens vs protoc, exclusion of codegen transitives). If Wire
  ever breaks the contract or a licence issue appears, fallback candidates: a vendored, forked minimal
  parser (unattractive) or `protoc-jar` at compile time only (rejected at runtime by ruling 2026-12-31,
  revisitable then) — record the re-decision in the ADR when it happens.
- **Q7. `Reframe` + PROTOBUF.** `confluent→confluent` re-frame (id rewrite, preamble verbatim, same message)
  is mechanically easy once the carried shell is exposed; rejected for v1 (no demand; New Idspace is a
  migration concern that first needs the registry-client story). The permanent failure message names it as
  unsupported.
- **Q8. Preamble encodings on read.** Accept both `00` (indexes `[0]`, what Confluent writes) and explicit
  `01 00`; reject `count>100`, truncated varints, preamble longer than the member. Writer always emits `00`
  for `[0]` (verbatim carry means "as received"). Confirmed sufficient for interop in task 5 fixtures.
- **Q9. Editions 2023 vectors** (`features.field_presence = EXPLICIT`, `field_presence = LEGACY_REQUIRED`
  where legal) — behaviour matches explicit `optional` by construction; add to task 2/3 fixture matrices;
  do not block on it.
- **Q10. Empty-but-framed members** (`0x00 ‖ id ‖ 0x00` and zero message bytes) — parse fails as
  non-conformance (static message); confirm the message does not leak framing bytes (it cannot).
- **Q11. Foreign-descriptor `DynamicMessage`s** reaching `validate()` (third-party step built its own tree
  from its own pool) — recursive re-validation is the chosen rule (cheap, catches everything except
  pool-mismatch identity, which is not checkable); document in artifact Javadoc.
- **Q12. `name()` collision for `protobuf-dynamic` token** — already owned by `TreeType.ProtobufDynamic`;
  two compilers reporting it from different classes fail configuration (existing SPI rule) — assert in
  IT for the built-in compiler (no action; recorded).
- **Q13. Determinism of re-encoded map order / unknown-field placement** — protobuf-java's order; not
  contractual; documented, not enforced (unedited members byte-splice; edited members are only
  schema-valid, not byte-stable).
