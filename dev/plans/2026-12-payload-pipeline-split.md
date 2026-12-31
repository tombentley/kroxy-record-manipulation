# Plan — The payload pipeline: SchemaResolution → Read → operations → Write; one fetch, one parse, identity carried end-to-end

**Status:** proposed — settled in owner review 2026-12-29 (rulings D1–D16 below); PR 1a (SPI additions), PR 1b (consumer
migration) and PR 1c (old case removed) implemented 2026-12-29; PR 2 (`SchemaResolution`, no parse) implemented
2026-12-30; PR 3a (`ReadAvro`) and PR 3b (`ReadJson`) implemented 2026-12-30; PR 4 (`SchemaValidation`) implemented
2026-12-30 — in two stages: the D7/E1–E3 module map landed first as a mechanical restructure (`manipulation-records` +
`manipulation-spi` + `manipulation-schema-model` → `manipulation-core`, packages unchanged;
`manipulation-framing-confluent` → `manipulation-registry-confluent`; `manipulation-schema-registry` dissolved —
`SchemaRegistryClientFactory` + `CompilerWirings` moved into registry-confluent with the client, the factory's
proxy-parser binding test moved into `manipulation-filter` to avoid an in-reactor cycle), then the plugin reworked in
`manipulation-core` as `validation.SchemaValidation`; PR 5 (`WriteAvro`, `WriteJson`, slim `Reframe` —
`targetId` binds wide with non-negativity at binding and the signed-int32 range enforced at record time, `encoding`
and the new `targetService` both optional, no registry I/O without `targetService`, `treeType` dropped) implemented
2026-12-30; PR 6 (delete `Deframe`, ITs + demos migrated — ITs green) implemented 2026-12-30 — the framed demo YAMLs
compose `SchemaResolution → ReadAvro`/`ReadJson`, the flagship `schema-registry-validate` demo splits AVRO and JSON
members across two topics (`orders`, `orders-json`; a pipeline names one read step, so one chain cannot read both),
`DeframeIT` folded into `SchemaResolutionIT`, and `missing-deframe.yaml` renamed
`missing-schema-resolution.yaml`; all framed demos re-walked end-to-end in the rig. PR 7a (docs — ADR 0029; the
plugin reference pages rewritten for the split head; a migration table module) implemented 2026-12-30. Amended 2026-12-30 (owner, during PR 2): the sketched `encoding:` in
the configured `schema:` block was misplaced — the Avro wire encoding is a reader concern and now lives on
`ReadAvro` (D8); the resolver carries no encoding. Supersedes the
`Deframe` / `SchemaRegistryValidate` two-plugin core laid down by ADR 0027 (it amends 0027; it does not undo the
"framing stripped once at the head" and "identity rides the payload" decisions). Amendments to unlanded plans listed
below, applied in the same change.

**Goal.** Split the fused deframe-then-parse head into the pipeline stages the data flow actually has —
resolve (id → schema), read (bytes → tree), operate (tree → tree), write (tree → bytes) — as composable,
independently configurable payload-scope steps. The split buys three things the fused head cannot express:

1. **Unframed, schemaless JSON** — parse JSON with Jackson (relaxable strictness) and nothing else (`ReadJson`).
2. **Unframed, schemaful payloads** — a schema attached by configuration (file, or registry reference), for topics
   whose members never carried a frame (`SchemaResolution{schema: …}`).
3. **One registry fetch per member, at the head; zero downstream** — the fetched (or configure-time-compiled)
   schema entry rides the payload; `Read`, `SchemaValidation`, `Write` never touch the registry.

**Non-goals.**

- **No schema registration / re-registration at record time.** Write-side resolve-by-id is all that exists;
  `Reframe` (kept, slim — see D10) may target an *existing* registry id. Ensuring a registry *has* a schema is a
  CI/operator concern and a later, additive `Frame`-style step; the design reserves the seam (the payload carries
  `(SchemaId, entry)` atomically — see D3), the implementation is out of scope.
- **No cross-format tree conversion** (Avro GenericRecord ⇄ JsonNode). Per-format `Read`/`Write` only.
- **No Protobuf** in this change. `PROTOBUF` is just another raw type + flavor; the open-format design (D6)
  must not preclude it, nothing more.
- **No schema swap on write** (re-encoding a tree against a *different* schema) — that is C2 from review, ruled
  out. Retagging machinery for non-schema-preserving plugins is **design-only** this change (D4).
- **No GUID framing, no AWS Glue.** Magic-byte int32 and the existing header-carried id framing stay (D13);
  Glue remains a future vendor module, GUID remains an unsupported Confluent 8.1.1+ framing.
- **No compatibility shim.** 0.1.0-SNAPSHOT; framed configs name the new steps explicitly; ITs, demos and docs
  move in the same change.
- **No performance work** beyond what the design yields (one fetch + one parse per member, memoized encode).

## The problem (today)

`Deframe` fuses three logically distinct stages — frame strip, registry resolution, and parse — into one plugin.
`SchemaRegistryValidate` is forced to be nearly-a-defram-ward again (re-fetch, flavor selection, a byte-path
fallback) because `Payload.Present` conflates unresolved and resolved bytes, and trees with untagged content.
Concretely:

- **Unframed JSON has no legitimate entry point.** Any JSON member must be deframed or fail closed. A schemaless
  JSON topic cannot be masked, validated or transformed at all.
- **Unframed-but-schemaful is unexpressible.** "Topic `foo` uses this Avro schema, topic `bar` that one" requires
  a frame on the wire; there is no way to say `schema: <file>`.
- **`SchemaRegistryValidate` is vestigial in strength but required in placement.** Its justification (post-mutation
  conformance on the carried tree) is real; its implementation carries an entire re-parse fallback path, compiler
  wiring machinery and a `service:` parameter — most of it reachable only by members no correct pipeline produces.
- **`Payload.Present` is doing three jobs** — raw bytes, unresolved-tagged bytes, resolved-and-parsed tree — so
  every step case-splits on presence and then re-discovers what it actually holds by tag-sniffing.

## Settled decisions (owner rulings, 2026-12-29)

**D1. `Payload` splits its `Present` case into three.** The sealed hierarchy becomes
`Null | Empty | Bytes | SchemaTagged | Tree`. `Null`/`Empty` are unchanged (presence is orthogonal).
`Bytes` is today's bytes-backed payload renamed. `SchemaTagged` = frame-stripped/unframed member bytes + the
schema identity + (optionally) the fetched entry, *pre-parse*. `Tree` is today's tree-backed payload: parsed,
codec-tagged, memoizing encode. `Payload.ofBytes()` normalises to `Bytes` (zero-remaining ⇒ `Empty`).

**D2. `SchemaResolution` is the only step that touches the registry at record time.** Two configuration shapes,
exactly one required:
- **Framed/registry**: `framing: confluent | header` (unchanged tokens) + `service:` + `idHeader`/`idBytes` for
  `header`. Per member: read the id from the frame (magic byte) or header (first occurrence wins, as today), fetch
  via the shared registry client (coalesced, compile-at-fetch, poison- and negative-cached, exactly as today),
  produce `SchemaTagged`. A malformed/absent frame ⇒ permanent, same `PermanentTransformException` semantics as
  today.
- **Configured schema** (no framing at all): `schema:` block with exactly one source —
  - `file: /path/to/schema` + `rawType: <token>` + `compiler: <implementation-name>` (file read + compile at
    **configure time**; hard fail at startup on missing/oversize/uncompilable/unknown-compiler — local files admit
    no excuse); identity = `FileSchemaId(rawType, sha256-hex)`;
  - `service: <name>` + `contentId: <int>` (registry-ref; **configure-time probe**: permanent problem ⇒ fail
    configuration, transport failure ⇒ degrade to record-time fetch with a warning; record-time resolve-by-id,
    B4-ruled).

  Members produce `SchemaTagged` with the configured schema attached; the wire bytes pass through verbatim.

`SchemaTagged` carries:
```
schemaId()        → SchemaId          // nullable in the SPI; never null from the built-ins
rawSchemaType()   → String (nullable) // open token; dispatch is by loaded compiler, never an enum
resolvedSchema()  → Object (nullable) // opaque; the built-ins attach a manipulation-schema-model SchemaEntry
payloadBytes()    → ByteBuffer        // unframed view (member post-prefix; raw bytes for configured mode)
memberBytes()     → ByteBuffer        // the member as it arrived (framing included) — retained, memoized encode source
framing()         → Framing           // OUT-OF-BAND descriptor when the id travels in a header, else null (in-band re-emits via the carried codec)
```

**D3. The `(SchemaId, entry)` pair is atomic, and the carried entry is authoritative.** Retagging replaces both
or neither; the boundary always encodes with the carried entry as writer schema and frames with the carried id.
A `Tree` whose declared identity is unframeable (framed emission required, id missing/foreign) ⇒ **permanent
failure at the boundary naming the step that produced the tree** — never emit under a stale id, never emit
unframed silently. In an unframed pipeline retag is trivially safe (no id on the wire). Id-only payloads
(entry absent) are **not a supported state** for the built-ins — a third-party resolution step producing one
fails like any malformed payload at the first consuming step. (Owner ruling, review questions 1–3.)

**D4. Retagging is design-only in this change.** The SPI javadoc documents the pair invariant (D3) as the
contract a schema-changing plugin relies on; no `PayloadContext#retag` hook, no built-in schema-changing plugin.
`AvroRedaction` stays schema-preserving. The hook is a small additive follow-up for another session. (Owner ruling.)

**D5. The payload's identity is a typed, methodless-ish `SchemaId`.** `interface SchemaId` with value-semantic
equality, `toString()` only (implementations are records; `ContentId(int)`, `GlobalId32(int)`, `FileSchemaId(rawType, sha256Hex)`,
and a future vendor `GlueId`). `Payload.schemaKey()` is renamed **`schemaId()`**, typed `SchemaId`. No enums
anywhere in dispatch; `rawSchemaType()` is an open, case-insensitive string token (`AVRO`, `JSON`, future
`PROTOBUF`, third-party tokens) matched against loaded compilers exactly as the registry fetch does today.
(Owner rulings, A1/A3.)

**D6. Open-format extensibility is a first-class design constraint.** No switch on format tokens anywhere in the
common core. A third-party format = its own compiler plugin + its own `Read<X>`/`Write<X>` + (optionally) its
own framing family module. The built-in readers dispatch by "the artifact the loaded compiler for this raw type
produces", not by an enum. `SchemaValidation` validates whatever tree its entry carries.

**D7. Module map changes — existing modularization is explicitly not preserved.**
- **`manipulation-core`** (new, replaces `manipulation-records` + `manipulation-spi` + `manipulation-schema-model`):
  record model, payload cases, service contracts, `SchemaId`/`TreeType`/`SchemaEntry`/`SchemaCompiler`/exceptions,
  and — because under D2 downstream steps no longer need a registry — `SchemaValidation`. Depends on nothing in-repo.
- **`manipulation-registry-confluent`** (renamed `manipulation-framing-confluent`): the ccompat/Confluent client
  and the in-scope framing families (magic byte int32; header-carried 4/8-byte int ids). One module today — ccompat
  is close enough to Confluent to share; the SPI stays open for a dedicated Apicurio-native module (or a Glue
  module) later **without SPI modification**. Registry vendor is selected by the classpath; the *identification
  scheme* (int32 vs int64 vs …) is service configuration, a registry-specific detail.
- **`manipulation-format-json-jackson2`** gains `ReadJson` + `WriteJson`; **`manipulation-format-avro-generic`**
  gains `ReadAvro` + `WriteAvro`. Per-format plugins, each with its own config class.
- **`manipulation-frame` survives — thin.** It depends on core + the registry module + the format modules
  (shell codecs), which is precisely the direction core cannot go in (core must not depend on formats or
  registries). It hosts the two steps that need both worlds: `SchemaResolution` (frame strip is
  family-specific) and a slim `Reframe` (id is a core type, but shell tagging is format code).
- **`manipulation-schema-registry` is dissolved**: `SchemaValidation` moves to **`manipulation-core`** — under
  the carried-entry model it needs nothing outside core (tree-typed check against the carried entry's artifact).
- `manipulation-plugins`, `manipulation-filter` (the `ApplyTo` bridge), `manipulation-budget`,
  `manipulation-validation-check`, `manipulation-json/avro-validate`, `manipulation-avro-redaction`, path modules:
  case-rename migration only (D1), no behavioural change.

**D8. Per-format Reads, own config classes.** `ReadJson` accepts `Bytes` (schemaless — the new capability) or
`SchemaTagged` (raw type JSON; parse only, **never** the validating artifact — validation belongs to
`SchemaValidation`); config = the Jackson feature-override maps (`readFeatures`, `deserializationFeatures`), same
machinery as `JsonCodec`. `ReadAvro` requires `SchemaTagged` of raw type AVRO (or a foreign raw type ⇒ permanent
naming it). Optional `encoding` — `binary` (default) | `json` — names the member's wire encoding: `binary` decodes
through the bounded validating artifact read (pre-flight walk always on, `avroMaxDecodedItems` moved here from
`Deframe`/`SchemaRegistryValidate`; the walk is a binary-decoder concept and does not apply to `json`), and `json`
decodes through Avro's JSON decoder (`GenericDatumReader` + `jsonDecoder`; no item-count bound exists for the JSON
encoding). A mismatch between the configured encoding and the bytes on the wire fails as ordinary non-conformance,
permanently. Both case-split `Null` through and fail `Empty` permanently.
One tree per member across the chain (tag reuse), as today.

**D9. `SchemaValidation` is `SchemaRegistryValidate` reworked.** Rename (class, service registration, package-info,
docs). Tree-only: `Null` passes reference-identical; `Empty` fails permanently; `Tree` is validated via the
carried entry's artifact (`entry.compiledAs(…, flavor)`) — JSON: NetworkNT tree check; Avro: the tree-typed
conformance check. **No `service:` parameter at all** — the carried entry is authoritative (D2/D3); an absent
entry ⇒ permanent naming the missing resolution step. Deleted along with the byte path: `avroMaxDecodedItems`
(moved to `ReadAvro`), `compilerDefaults`, the `preFlightWalk` wiring, the shell-matching code. Kept: `treeType`
pin and the single-loaded-compiler-per-raw-type ambiguity failure. Reference-identical on success, as today.

**D10. Per-format Writes, optional; the boundary is the default encoder.** `WriteJson` / `WriteAvro` (format
modules) re-tag the carried tree with a writer codec configured from the plugin's config — `WriteAvro{encoding: json}`
is the Avro binary→Avro-JSON encoding migration (id unchanged). `WriteJson` v1 has no knobs beyond the shared
re-targeting ones (defaults are fine for a proxy). No terminal `Write` is required: an unconfigured boundary
encodes via the carried codec, exactly as today, and an unedited member ships its original bytes verbatim.
Concurrently, `Reframe` is **kept slim**: `targetId: <int>` (magic-byte int32 family; registry migration to a
pre-existing/pre-registered id), optional `encoding`, optional `targetService:`. No typed-id parsing from config,
no registration. *(Open point, default keep — see below.)*

**D11. Configured-schema compile is fail-fast; registry-ref probe is degrade-gracious.** File mode: any fault ⇒
`PluginConfigurationException` at startup. Registry-ref mode: attempt fetch+compile at configure time; permanent
fault (unknown id, broken/uncompilable schema) ⇒ fail configuration; transport fault ⇒ log a warning and degrade
to record-time fetch (a registry outage must not stop the proxy — today's behaviour, kept deliberately).

**D12. File-mode identity is content-derived.** `FileSchemaId(rawType, sha256Hex)` — identical schema content at
two paths shares an identity and a tag; the path is never on the wire and never tagged-compared.

**D13. Header framing stays — it ships today and has users.** `framing: header` (magic-byte-free id in a record
header, 4- or 8-byte signed big-endian) remains fully supported: the out-of-band `Framing` descriptor SPI type
stays, rides `SchemaTagged`/`Tree`, and `ApplyTo`'s boundary header-rewrite (rewrite stale occurrences with the
carried id, uniform across duplicates, never re-inject a removed header) survives unchanged. Magic-byte int32
remains the other in-scope family. GUID framing still unsupported (different registry API); Glue still a future
module. (Owner ruling, Q5=b.)

**D14. Failure taxonomy is unchanged.** Permanent (framing absent, unknown id, non-conformance, missing carried
schema, fail-closed boundary) ⇒ `PermanentTransformException`/`SchemaConformanceException`; temporary
(registry 5xx/unreachable) ⇒ `TemporaryTransformException`; nothing becomes retryable that isn't today; log and
`recordErrors` rules unchanged (static messages, code + locator only). `ApplyTo`'s memcmp `keep()` downgrade and
its header-rewrite exemption continue to apply (bytes compare is over the retained original).

**D15. No `service:` on `SchemaValidation`/`ReadAvro`/`ReadJson` — the registry is only ever named on the head.**
This is the whole point of carrying the entry end-to-end: a fully configured registryless pipeline names no
registry anywhere, and two different steps never disagree about which registry they mean.

**D16. One fetch, one parse.** Resolution fetches once (coalesced; configure-time compile for file mode); the
entry is carried; the Avro parse happens once (at `ReadAvro`); `SchemaValidation` never parses. The counting-codec
test (`aFramedAvroMemberIsParsedExactlyOnceAcrossSteps`) is ported to the new shape as a build-enforcing contract.

## Configuration surface (sketch)

```yaml
# (1) Framed Avro, Confluent ccompat — the common case
- plugin: ApplyTo
  config:
    recordMember: recordValue
    via:
      plugin: Chain
      config:
        steps:
          - plugin: SchemaResolution
            config: { framing: confluent, service: registry }
          - plugin: ReadAvro
          - plugin: SchemaValidation
          - plugin: AvroRedaction
            config: { … }

# (2) Framed JSON
          - plugin: SchemaResolution
            config: { framing: confluent, service: registry }
          - plugin: ReadJson
          - plugin: SchemaValidation

# (3) Unframed schemaless JSON — no registry anywhere
          - plugin: ReadJson
            config: { readFeatures: { ALLOW_JAVA_COMMENTS: true } }
          - plugin: JsonPropertyDeletion

# (4) Unframed JSON, schema from a file — egress-of-a-legacy-system scenario
          - plugin: SchemaResolution
            config: { schema: { file: /etc/kroxylicious/orders.schema.json, rawType: JSON, compiler: JsonSchemaCompiler } }
          - plugin: ReadJson
          - plugin: SchemaValidation

# (5) Unframed Avro, schema from a file, registryless
          - plugin: SchemaResolution
            config: { schema: { file: /etc/kroxylicious/orders.avsc, rawType: AVRO, compiler: AvroSchemaCompiler } }
          - plugin: ReadAvro
            config: { encoding: binary }  # optional; binary (default) | json — the wire encoding is a reader concern
          - plugin: AvroRedaction

# (6) Header framing (Apicurio header ids — kept, D13)
          - plugin: SchemaResolution
            config: { framing: header, service: registry, idHeader: __value_schema_id, idBytes: 4 }
          - plugin: ReadAvro
          - plugin: SchemaValidation
```

`WriteAvro{encoding: json}` / `WriteJson` slot in anywhere after the reads as optional steps. `Reframe` (slim)
slots in where a re-targeting to an existing registry id is wanted.

## Module map (before → after)

| Today | After |
|---|---|
| `manipulation-records` + `manipulation-spi` + `manipulation-schema-model` | **`manipulation-core`** (merged; gains the `SchemaRegistryClient` named-service SPI interface — implementations live in vendor modules) |
| `manipulation-framing-confluent` | **`manipulation-registry-confluent`** (renamed; ccompat included; header framing kept) |
| `manipulation-frame` (Deframe, Reframe) | kept, thin — `SchemaResolution` + slim `Reframe` (frame strip and shell tagging are family/format code; core must not depend on them) |
| `manipulation-schema-registry` | dissolved — `SchemaValidation` → **`manipulation-core`** |
| `manipulation-format-json-jackson2` | + `ReadJson`, `WriteJson` |
| `manipulation-format-avro-generic` | + `ReadAvro`, `WriteAvro` |
| everything else | D1 case-rename migration only |

Dependency direction: format modules, registry module, plugins and filter all depend on `manipulation-core`;
format modules and the registry module are siblings (neither depends on the other); `manipulation-frame` may
depend on all three. Core depends on nothing in-repo.

## Implementation sequence (~2kloc max per PR)

1. **PR 1a — SPI additions, additive.** `Bytes`/`SchemaTagged`/`Tree` added alongside `Present` (sealed-permits
   extension); typed `schemaId()` (with `@Deprecated` `schemaKey()` delegating); `resolvedSchema()`; package-info;
   SPI unit tests (all cases, pair-atomicity, memoized-encode provenance). `SchemaId` interface + `ContentId`/
   `GlobalId32` move here + `FileSchemaId` added. ~1.3k lines.
2. **PR 1b — Consumer migration.** `ApplyTo` bridge (framing rewrite re-pointed at the new cases; memcmp `keep()`
   preserved — header framing kept in scope), `Deframe`/`SchemaRegistryValidate`/`Reframe` internals onto the new
   cases with **zero behaviour/config change**, format modules, gates, `package-info.java`s, `ApplyToFramingTest`
   re-baselined. Mechanical. ~1.8k lines.
3. **PR 1c — Remove the old case.** `Payload.Present` and `framedBytes()`-only paths deleted; `ofBytes` finalised;
   `spi-compatibility.adoc` `[#pre-freeze-changes]` entry. Green build throughout. ~0.8k lines.
4. **PR 2 — `SchemaResolution` in `manipulation-frame`** (kept module). Configured modes (file compile-at-configure-time;
   registry-ref configure-time probe with degrade) + framed mode (no parse; fetch-at-head; entry attached;
   `FileSchemaId`; framing descriptor attached for header family); `FramingSupport` generalised; full failure-mode
   suite ported from `DeframeTest`. `Deframe` still present (unused after PR 6). ~1.8k lines.
5. **PR 3a — `ReadAvro`** (format-avro). Bounded validating decode; `avroMaxDecodedItems` moved here; `encoding`
   (`binary` default | `json`) accepted here — the wire encoding is a reader concern, not a resolver concern; shell tag;
   original-bytes retention; `Tree` output; counting-codec "exactly one parse" test. ~1.2k lines.
6. **PR 3b — `ReadJson`** (format-json). Schemaless + schemaful modes; strict Jackson with `readFeatures`/
   `deserializationFeatures` overrides (clone of `JsonCodec` machinery); empty/initial-content ⇒ permanent; raw-type
   JSON dispatch for `SchemaTagged`. ~1.2k lines.
7. **PR 4 — `SchemaValidation`** (renamed plugin; core). Tree-only; carried entry authoritative; `service:` and
   the whole byte-path/`compilerDefaults`/`avroMaxDecodedItems`/`preFlightWalk` machinery deleted; `schemaKey()`
   sites updated to `schemaId()`; tests ported and pruned; new test: no registry interaction. ~1.6k lines (mostly
   deletions). *(As implemented: the module merge landed first (the D7/E1–E3 map) as a mechanical restructure;
   the plugin landed in `manipulation-core` under package `validation`. Two additive SPI members were required and
   landed with it — `spi.payload.PayloadValidatingParser<T>` (the tree-typed check the carried artifacts already
   implement: `validate(T tree, ParseOptions)`; the built-in `AvroSchemaParser`/`JsonSchemaParser` now implement
   it) and `Payload#tree()` (the carried tree for the `Tree` case — previously reachable only through
   `as(codec)` with a codec whose class core cannot name). Both are recorded in `spi-compatibility.adoc`
   [#pre-freeze-changes]. The single-loaded-compiler ambiguity failure is kept, re-expressed per carried entry
   (an entry carrying more than one flavor, absent a `treeType` pin, fails permanently naming the candidates) —
   there is no startup enumeration any more. Pipeline-level tests (`Chain[FailOnNull, Deframe, SchemaValidation]`,
   the batch attribution test and the full-pipeline YAML binding test) moved into `manipulation-filter`.)*
8. **PR 5 — Writes.** `WriteAvro` (`encoding: binary|json`), `WriteJson` (default strict; no knobs v1) in format
   modules; slim `Reframe` stays in `manipulation-frame` (`targetId: <int>`, `encoding`, `targetService`);
   `ReframeTest` ported/slimmed. ~1.2k lines. *(As implemented: `WriteAvro`'s `encoding` is optional, defaulting
   to `binary` (the carried encoding is kept only where it is observable — framed members; unframed members are
   always re-tagged). `WriteJson` binds an empty config and rejects unknown keys at binding. `Reframe`'s
   `targetId` binds as a wide JSON number — non-negative at binding, the signed-int32 range enforced at record
   time against the member's framing — and `treeType` was dropped. Without `targetService` `Reframe` performs no
   registry I/O: the carried entry rides under the new id; with it, the target entry is fetched at record time
   and carried in its place (the sanctioned exception to naming the registry only on the head). The stale
   `service` key is gone — no shim. A pre-parse member is refused by the writers and by `Reframe` naming the
   missing read step, and an unframed member is refused by `Reframe` naming encoding changes as the writers' job.)*
9. **PR 6 — Delete `Deframe`, slim/remove dead code, migrate ITs + demos + configs.** `DeframeIT` →
   `SchemaResolutionIT`; framed demo YAMLs and READMEs re-walked; `missing-deframe.yaml` →
   `missing-schema-resolution.yaml`; `manipulation-it` green. ~1.5k lines (mostly YAML + test renames).
   *(As implemented: `Deframe` and `DeframeTest` deleted along with the `FramingSupport` helpers only it used
   (`treeTypeToken`, `selectTreeType`, `checkPinAtStartup`); the service registration drops the class; the filter
   pipeline tests moved onto `Chain[FailOnNull, SchemaResolution, ReadAvro, SchemaValidation]` (the mixed
   AVRO/JSON batch is homogeneous AVRO now — one Chain cannot run two readers). `SchemaValidationIT` gained a
   format parameter on its chain builder (AVRO chains for everything except the JSON cases). The ITs carry
   explicit `config: {}` for the readers (an absent `config:` binds `null`, which `ReadAvro.configure` rejects —
   same convention as the other built-ins). The flagship demo splits AVRO and JSON members across two topics
   (`orders`, `orders-json`) because one Chain names one read step; `demo/rig/up.sh` creates `orders-json`.
   The demos were re-walked in the rig end to end (produce/consume, masked fetch path, the fail-closed
   variant and the misconfiguration B4 case); two latent demo bugs surfaced and were fixed: an unquoted
   `kind: null` in the AvroDomainValidation fixtures (YAML nulls it; the binding requires the string `null`,
   quoted) and, in passing, the stale `missing-schema-resolution.yaml` narrative.)*
10. **PR 7a — Docs: ADR 0029** (payload pipeline split; supersedes the `Deframe`/`SchemaRegistryValidate` core of
    ADR 0027, keeps 0027's head/carry/re-frame decisions) **+ plugin-developer-guide modules** (new
    `ref-plugin-schema-resolution.adoc`, `ref-plugin-read-json.adoc`, `ref-plugin-read-avro.adoc`,
    `ref-plugin-write-*.adoc`, `ref-plugin-schema-validation.adoc`; rewrite `ref-plugin-deframe/schema-registry-validate/reframe.adoc`),
    `con-payload-scope-shapes.adoc`, `proxy-user-reference.adoc` assembly, migration table old → new, `spi-compatibility.adoc`. ~1.5k lines.
    *(As implemented 2026-12-30: ADR 0029 added and the status lines of 0027/0023/0016 re-pointed to it (the ADRs
    themselves not rewritten). New pages `ref-plugin-schema-resolution.adoc` (anchor `schema-resolution`),
    `ref-plugin-read-avro.adoc`, `ref-plugin-read-json.adoc`, `ref-plugin-write-avro.adoc`, `ref-plugin-write-json.adoc`
    (anchors `read-avro`/`read-json`/`write-avro`/`write-json`) and `ref-migration.adoc` (anchor `migration` — the
    old → new table, module renames, a migration checklist; included in the Proxy User reference ahead of
    troubleshooting). `ref-plugin-deframe.adoc` deleted; `ref-plugin-schema-validation.adoc` and
    `ref-plugin-reframe.adoc` rewritten (the validation anchor `schema-registry-validate` is kept — it is a live
    link target; the deframe anchor is gone, all `<<deframe>>` references re-pointed to `<<schema-resolution>>`).
    Every plugin page whose example pipeline named the fused head re-walked (`avro-redaction`, `avro-domain-validation`,
    `json-domain-validation` — pipeline examples gain the read step; failure-table rows and ordering prose updated);
    `proc-installing.adoc`'s jar table names the new plugins per format module; `con-payload-scope-shapes.adoc`
    gained the four-stage pipeline framing for plugin authors; `proxy-user-reference.adoc` includes the new pages
    (head → readers → validation → writers → reframe) and the migration table. `spi-compatibility.adoc` needed no
    change — the pre-freeze entries already cover the split (PR 1c + PR 4's `PayloadValidatingParser`/`tree()`), and
    this PR changes no SPI; the touched pages render warning-free under the docs build (`attribute-missing: warn`,
    fail-on-INFO). The domain-validator and mask pages note the read step ahead of them, and the tree-reuse
    caveat is worded to match the code of the fetch-path plugins (`AvroRedaction`, `AvroDomainValidation`,
    `JsonDomainValidation` — they reuse the carried tree only when a framing descriptor rides the payload, i.e.
    header framing; otherwise they re-decode the unframed bytes once through the bounded artifact).)*

**Amended 2026-12-30 (owner-approved follow-up):** the byte-path fallback is gone everywhere. `AvroRedaction`,
`AvroDomainValidation` and `JsonDomainValidation` take the datum from `Payload#tree()` (admissibility-gated via the
carried entry's artifact — the same tree-typed check `SchemaValidation` runs); a byte-carrying non-tree member
fails permanently naming the missing step; `service:` is dropped from all three (the carried entry is
authoritative, completing D2's "zero downstream registry I/O"), `avroMaxDecodedItems:` from the two Avro
plugins, and `treeType:` from `JsonDomainValidation` (the pin warning derives from the entry's single JSON flavor,
skipped when ambiguous). `AvroRedaction` gained `encoding: binary|json` — required in effect for an unframed matched
member, whose carried encoding is unobservable. The JSON edit plugins (`JsonPatchApplication`, `JsonPropertyDeletion`)
now re-tag edited members with the member's own framing shell (`JsonFramedShells#retagShell`); edits previously
dropped the framing and the identity at the boundary. D16's "domain validators keep their own `service:`"
consequence is superseded — see ADR 0029's Notes (as built).

11. **PR 7b — Module READMEs + demo READMEs + root README table** per AGENTS.md skeleton (frame module gone;
    core/registry-confluent rows; threat tables: resolution's configure-time compile of trusted local files;
    `ReadJson` override maps as trusted config; unframed passthrough). ~1k lines.

Dependency order: 1a → 1b → 1c → 2 → {3a, 3b} → 4 → 5 → 6 → {7a, 7b}.

## Amendments to unlanded plans (apply in the same change)

- `2026-12-domain-validation.md` (+ `-avro`/`-json`/`-protobuf`): the "parse at the head" plumbing reads as
  `SchemaResolution → Read → …`; failure-mode tables otherwise unchanged.
- `2026-12-avro-mask-fetch-path.md`, `2026-12-field-encryption.md`, `2026-12-protobuf-masking.md`: reference the
  new head/readers; `Reframe` references slimmed.
- `2026-12-payload-header-editing.md`: boundary header-rewrite now re-points at the new cases (header framing
  kept — D13); the plan's SPI-change section gains the case rename.
- `2026-12-post-merge-mop-up.md`: module-rename checklist (`manipulation-core` introduced;
  `manipulation-registry-confluent` renamed; `manipulation-frame` reduced to `SchemaResolution` + `Reframe`;
  `manipulation-schema-registry` dissolved).
- `2026-12-framing-pipeline.md` / ADR 0027/0023: marked superseded-in-part by ADR 0029 in the ADR (not rewritten).

## Acceptance

- One fetch per member at the head; downstream steps perform zero registry I/O (unit test: a counting
  `SchemaRegistryClient` wrapped around the pipeline).
- One Avro parse per member across the chain (ported counting-codec test).
- Unedited framed record ⇒ `RecordEdit.keep()` (memcmp preserved), header-framed value bytes byte-identical;
  id header rewritten uniformly when the carried id changed.
- Framed config **without** `SchemaResolution` fails permanently naming the missing step; `SchemaValidation`
  without a resolving step fails likewise.
- A file-configured AVRO pipeline runs end-to-end with **no registry service anywhere in the config** (IT with
  no registry container).
- A schemaless JSON pipeline runs with no `service:` anywhere (IT).
- `SchemaValidation` performs zero registry calls and zero parses (unit test).
- Failure taxonomy unchanged: temporary/permanent split identical to today's ITs.
- All demos re-walked (`down.sh` → `up.sh` → produce/consume); `proxy-misconfiguration` demonstrates the
  missing-resolution failure.

## Risks

- **Every framed config breaks until updated** (record-time missing-step failures). Accepted — no release exists;
  ITs and demos move in the same change; the failure message names the new step and the migration table ships in
  the docs.
- **SPI-case exhaustiveness in third-party code** breaks (sealed hierarchy gains cases). Pre-freeze, accepted;
  recorded in `spi-compatibility.adoc`.
- **Macro-churn in `ApplyToDeal`** — the header rewrite and memcmp paths are the load-bearing boundary logic;
  their tests are the ones to port first and most carefully.
- **`SchemaTagged` allocation on the JSON path** — no fetch means JSON members now pay only the parse; watch
  allocation in `ReadJson` for the schemaless hot path (mapper construction is shared/static — do not regress it).
- **Module merge (`manipulation-core`) is a big-bang diff** to every POM/README; it is mechanical but reviewers
  should not also review behaviour in the same PR — the merge lands in 1a/1c, the behaviour in 2+.
- **`writeFramed` retention semantics** for the new `Tree`/`SchemaTagged` (original buffer retained for verbatim
  unedited emission) must not leak buffers past the record's processing — the existing rules carry over, restated
  on the new cases.

## Owner rulings (settled 2026-12-29)

1. **A1** — typed methodless-ish `SchemaId`; `toString()` only; no `Long` payload identity (Glue-class ids are not numeric).
2. **A2/Carries** — either or both of id and entry may be carried; built-ins always carry both when resolving.
   Id-only unsupported. `(SchemaId, entry)` atomic pair; boundary encodes with carried entry; incoherent framed
   emission ⇒ permanent failure naming the step.
3. **A3** — `rawSchemaType` open string token; no enums in core dispatch; third parties bring their own compiler + Read/Write.
4. **B1** — one registry module today (ccompat ≈ Confluent); SPI open to future Apicurio-native / Glue modules without modification.
5. **B2** — magic-byte int32 + existing header framing in scope; GUID out, Glue out.
6. **B3** — identification scheme selection is a registry-service configuration detail, not a plugin-config token.
7. **B4** — resolve-by-id only; no runtime registration; re-registration is operator/CI tooling, later additive step if ever.
8. **C1** — registration out of scope for this change; the seam is D3/D10; nothing built.
9. **D1 (writes)** — per-format `WriteJson`/`WriteAvro`; `WriteAvro{encoding: json}` covers encoding migration; boundary implicit `bytes()` retained.
10. **Q5** — header framing **kept** (ships today, has users); GUID/Glue remain out.
11. **E1** — merge into `manipulation-core`. **E2** — core hosts core steps (`SchemaValidation`); `manipulation-plugins` untouched; `manipulation-frame` kept thin (`SchemaResolution`, `Reframe`). **E3** — rename to `manipulation-registry-confluent`.
12. **F1/F2/F3** — Protobuf out (design must not preclude); Avro-JSON wire encoding kept; no composite convenience plugins.

## Open points (defaults taken; flip on review)

1. **Slim `Reframe` kept** (registry migration to an existing int32 id). Default: keep. Alternative: drop; migration
   via operator pre-registration + `WriteAvro{encoding}` only.
2. **`WriteJson` v1 carries no writer knobs** (canonical encoder only). Default: none. Add on demand.
3. **`Retag` SPI hook deferred** to another session (D4). Default: no code this change.
4. **`SchemaValidation` drops `service:` entirely** (carried entry or permanent). Default: drop. Add a fetch
   fallback later only if a third-party id-only producer ever needs it (A2 ruling says no).
5. **Module names** — `manipulation-core`, `manipulation-registry-confluent`. Default: as shown.

## Risks already accepted by ruling

- No schema registration at record time (C1/B4) — migration tooling stays out-of-band.
- Retagging unbuilt (D4) — schema-changing plugins are third-party-only until D4 lands.
- `SchemaValidation` cannot check members it did not resolve (D9) — by design; configure `SchemaResolution`.
