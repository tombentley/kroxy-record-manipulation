# manipulation-core

The layer every other module builds on: the record engine, the plugin SPIs and the schema model — one module,
nothing in-repo beneath it.

## What this module does

`manipulation-core` decodes record batches off the wire into zero-copy views (`BatchView`, `RecordView`), lets the
caller decide per-record edits (`RecordEdit`, `BatchEdit`) and re-encodes them — preserving wire semantics — and
defines what a plugin is: record-scope (`RecordTransformService`, invoked once per record) and payload-scope
(`PayloadTransformService`, once per member) steps, both returning sealed outcome types and both signalling
failure the same way, plus the named-service contract (`ServiceFactory`) for filter-scoped resources. It also
carries the schema model a registry serves — `TreeType`, `SchemaCompiler`, `SchemaEntry`, `SchemaCompilers` and
the shared failure types (`schema.model.exception`). It also ships one built-in plugin: `SchemaValidation`, the
payload-scope conformance step (carried-entry authoritative; the tree the pipeline carries is validated against
the entry's artifact for the selected flavor — never edits a member; on success the member is returned
reference-identical). It is usable directly as a library, independent of the filter. It is ported from
Kroxylicious; the ported files retain the Kroxylicious Authors copyright headers
(see `CONTRIBUTING.md` and `etc/license-kroxylicious.txt`).

## Public API

**Public API, covered by the SPI-compatibility policy** — the package
`io.github.tombentley.kroxylicious.manipulation.records` (the engine types that appear in the plugin
contracts) and the four packages under `io.github.tombentley.kroxylicious.manipulation.spi`
(`spi.record`, `spi.payload`, `spi.error`, `spi.service`). Once the freezing release is cut, evolution is
additive-only within a major line and the `api-compat` japicmp gate enforces it in CI. See
[docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) ("policy at a glance").

**Internal to this project; deliberately unfrozen** — the schema model packages
(`io.github.tombentley.kroxylicious.manipulation.schema.model` and `.exception`): young, tracks the format
extraction, no stability promise; they carry no Kroxylicious dependency.

The engine depends directly on Kroxylicious's **internal** record model
(`io.kroxylicious.kafka.common.record.internal.*`), which carries no stability promise; the pinned
`kroxylicious.version` must match the Kroxylicious deployment you run. The vendored Kroxylicious record model is
re-exposed here at normal (compile) scope — it is the seam `spi.*` avoids re-exposing.

Javadoc is the contract — see the package documentation (`RecordFrames`, `TransformOptions`, `spi.payload`) for
the shape of use; unspecified behaviour is unspecified on purpose.

## Requirements

Requirements localised from the requirements document (IDs stable). Evidence cites classes and tests in this module unless stated.

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-ENG-01 | Unedited batches are copied byte-for-byte; unedited records in edited batches are spliced byte-identical; all-keep manipulations leave messages byte-identical. | `BatchEncoder`; `matchingAllKeepManipulationProducesByteEqualRecords` |
| FR-ENG-02 | Encoding preserves offsets, producer id/epoch, base sequence (carried implicitly by the batch-header copy), transactional flag and partition leader epoch; drop survivors keep offsets; all-dropped batches are retained empty. | `BatchEdit`; `fetchDropRemovesRecordAndPreservesSurvivorOffsets`, `droppingEveryRecordRetainsEmptyBatch` (ITs) |
| FR-ENG-03 | Control batches are copied verbatim, never decoded. | `BatchTransform`; `commitTransactionControlBatchIsCopiedThroughVerbatim` |
| FR-ENG-04 | Batches are emitted in wire order regardless of completion order. | `AsyncTransformDriver`; `emitsBatchesInOrderDespiteScrambledCompletion` (`manipulation-it` `OrderingIT`) |
| FR-BATCH-01 | `compressionType` re-encodes as `none`/`gzip`/`snappy`/`lz4`/`zstd` (`preserve` default); `shiftTimestampBy` adds a whole-millisecond delta. | `BatchEdit`, `BatchEncoder`; `RecompressionIT` |
| FR-PIPE-07 | At most `windowSize` transforms in flight per batch pass — the bound applies per transformation pass (one driver per partition per message, `windowSize` slots each), one slot per record; completions are marshalled back onto the assembly executor. | `AsyncTransformDriver`, `TransformOptions`; `oneWindowSlotIsOccupiedPerRecordAndStepsNeverOverlapForTheSameRecord` |
| FR-RES-03 | Decode enforces `decompressedBatchLimitBytes` (64 MiB) and `maxRecordsPerBatch` (10 000) *before* materialising offending bytes; YAML keys live under `resourceControl` (the engine receives them via `TransformOptions`/`DecodeLimits`). | `RecordStreamDecoder`, `DecodeLimits`; `recordDeclaringGiganticBodyIsRefusedBeforeAnyAllocation` |
| FR-SPI-01 | Record scope: `RecordTransformService` → `RecordTransform` returning `CompletionStage<StepOutcome>`, sealed over `StepEdit`; failures travel exceptionally and are reported to later steps via `recover`. | `spi.record`; `StepOutcomeTest` |
| FR-SPI-02 | Payload scope: `PayloadTransformService` → `PayloadTransform` over a presence-aware `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree`), completing with a `Result` (`Value` / `Problems` / `Clear`), with `PayloadCodec` and `CodecTag`. Parse-and-check vocabulary: `PayloadParser`, `PayloadValidatingParser` (the tree-typed check), `ValidationProblem`, `ParseOptions`, `SchemaConformanceException`. | `spi.payload`; `PayloadTransformServiceTest`, `ValidationProblemTest`, `ParseOptionsTest`, `ResultTest`, `SchemaConformanceExceptionTest` |
| FR-SPI-03 | `Payload` reuses a carried tree iff codec class `==`, `schemaKey` equal, tree type matches; else encode once and re-parse; writes encode lazily, at most once. | `Payload#as`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| FR-SPI-04 | `PayloadContext` exposes topic, partition (boxed), subject and accumulated headers in a managed pipeline; null/empty out-of-band (`PayloadContext.simple()`). | `PayloadContext`; `nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline` |
| FR-SPI-05 | `TransformException` sealed over `PermanentTransformException` / `TemporaryTransformException`; `SchemaConformanceException` is a permanent, payload-fault outcome of the parse-and-check channel; `ValidationException` is its sibling for business-domain rule violations — same capped, defensive-copied `ValidationProblem` list, distinguished by type, never by message text. | `spi.error` |
| FR-SPI-06 | Initialization contexts offer `pluginInstance` and `serviceClient`; the service creation context offers `pluginInstance` and `pluginImplementationNames` instead — a service is not a step, so no `serviceClient`. | `RecordInitializationContext`, `PayloadInitializationContext`, `ServiceInitializationContext` |
| FR-SPI-07 | The test-jar ships `PayloadCodecConformanceTest`; `manipulation-sdk` ships the shared `RecordMemberTarget` grammar. | `pom.xml`; `RecordMemberTarget` |
| FR-SR-07 | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; duplicate (raw type, tree type) capability fails configuration naming both classes and code sources; token names unique across loaded compilers (enforced separately). | `SchemaCompiler`, `SchemaCompilers`; `SchemaCompilersTest` |
| FR-SR-03 | Content failures are permanent (`RegistryContentException`), transport failures temporary (`RegistryUnavailableException`), 404 permanent-but-own-type (`SchemaNotFoundException`); categorisation never diverges between client, plugin and consumers. | `schema.model.exception` package; `SchemaExceptionsTest` |
| NFR-PERF-03 | Views are zero-copy and valid only during one invocation; unchanged members are not re-encoded. | `BatchView`, `RecordView`, `ResolvedRecord` |
| NFR-COMPAT-01 | From the freezing release, the covered packages evolve additively within a major; the `api-compat` japicmp gate breaks the build on binary incompatibility or semver violation, 0.x included. The gate is disabled in CI until the freezing release is published.[^gate] | `pom.xml`; `docs/spi-compatibility.adoc#what-the-gate-checks` |
| NFR-COMPAT-02 | CI resolves the baseline via `etc/resolve-api-compat-reference-version.sh`; inert with no release, failing if a release exists but cannot be resolved. **Disabled in CI until the freezing release is tagged and published.**[^gate] | `.github/workflows/ci.yml` |
| NFR-COMPAT-03 | Sealed `StepOutcome` (`StepEdit` only), `TransformException`, `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree`) and `Result` (`Value` / `Problems` / `Clear`) fixed per SPI major; `CodecTag` shape frozen; javadoc is the contract. | `docs/spi-compatibility.adoc#policy-at-a-glance` |
| NFR-DEP-02 | `kroxylicious-identity-api` `provided`; `kroxylicious-api` re-exposed at normal scope. | `pom.xml`; `dev/upgrading-kroxylicious.md#where-the-binding-lives` |
| NFR-DEP-03 | Codec classes and SPI packages are never shaded/relocated (the `CodecTag` identifies a codec by `Class`; relocation silently deopts every tag check). | `spi.payload.package-info` ("Shading") |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — a compiler that fetches a remote `$ref` is broken, not helpful. Contract obligation; enforcement lives in the format modules. | `SchemaCompiler` javadoc |
| UC-3 (collaborates) | Registry-framed, schema-conformant validation; end-to-end evidence lives in `manipulation-it`. | `SchemaValidationIT` (`manipulation-it`) |
| FR-SR-01 | A member targeted by the enclosing `ApplyTo` step must arrive as a `Payload.Tree` produced by a resolving step and a read step, carrying the entry; the carried tree is validated against the entry's artifact (tree-typed conformance); never edits the member. Key and value are checked by separate `ApplyTo` steps.[^sr01] | `validation.SchemaValidation`; `SchemaValidationTest` |
| FR-SR-02 | Absent members transit unchanged by default (pass-through, reached by composition); failing them is opt-in by composing a `FailOnNull` gate in the pipeline; zero-byte members fail with `SchemaConformanceException`. | `SchemaValidationTest` (`nullMemberIsReturnedReferenceIdentical`, `emptyMemberFailsWithSchemaConformanceException`); `SchemaValidationIT` |
| FR-SR-03 (as built on this step)[^sr01] | Non-conformance, a missing/foreign carried schema and a fetch-time flavor failure are permanent (`SchemaConformanceException` / `PermanentTransformException` / `RegistryContentException`); the step performs no registry I/O, so no temporary case exists on it. Temporary (transport) failures exist only on the resolving step and its client. | `SchemaValidation` javadoc; `SchemaValidationTest` failure-arms |
| FR-PLG-05-adjacent | Tombstone (absent member) handling is per member; a record whose **value** is a tombstone can still fail on its **key**. | `SchemaValidation` javadoc; `SchemaValidationIT` (`keyAndValueAreValidatedIndependentlyThroughSeparateApplyToSteps`) |

Collaborates on: FR-PIPE-01…06 (the engine executes the pipeline; the record-axis pipeline lives in
`manipulation-filter`), FR-ERR-05 (decode/engine failures surface as unattributable failures → `fail`), NFR-SAFE-01
(fail closed), NFR-DEP-01.

[^gate]: Corrected wording: NFR-COMPAT-01/02 said the gate runs in CI from the first release. Because the freeze
    is now designated separately rather than tied to a version, the `api-compat-reference` CI job is disabled until
    the freezing release is published (`dev/adrs/0008-spi-compatibility-gate-and-freezing-release.md`). The gate
    can still be run locally with `-Dapi.compat.reference.version`.

[^sr01]: Corrected wording: the pre-split requirement (recorded in the retired `manipulation-schema-registry`
    README) spoke of the member being "deframed" and the id being "registered". Under the carried-entry pipeline
    the validation step does not look at the wire and never talks to a registry — a member arrives as the tree a
    read step produced, with the resolved entry riding it; the carried entry is authoritative (resolve once at
    the head; zero downstream registry I/O).

## Threat model

**Trusted:** the owning framework's assembly thread and its executor; plugins invoked through the engine, within
their validity window; the Proxy User (classpath ownership) — plugins, first- and third-party, anywhere on the
classpath, are classed trusted; that ownership is the project's accepted top-level risk. **Untrusted:** the
record bytes on the wire, the Kafka clients that produced them, the brokers that store them — and every response
the schema registry produces, including the schema documents, until parsed and bounded.

| Threat | Mitigation |
|---|---|
| Decompression bomb (tiny wire record → gigabytes materialised) | `RecordStreamDecoder` pre-flight: byte and record-count caps checked before materialisation; `DecompressionLimitException` fails the batch |
| Hostile nested-message batch (huge nested count) | Same pre-flight counts nested messages without materialising them |
| Batch claims vs reality mismatch (magic, counts, CRCs) | Decoder validates; CRC failure or inconsistency fails the batch — never emitted |
| Record mutation breaking transactional/offset invariants | Offsets, producer id/epoch, base sequence, transactional flag, leader epoch are not editable; control batches copied verbatim |
| Legacy (magic < 2) batches mis-encoded after edits | Legacy batches with a non-keep edit fail closed; delete-horizon batches with timestamp edits fail closed |
| Plugin writes through a read-only view | Views are read-only; `put`/`compact` throw `ReadOnlyBufferException` |
| Plugin retains a view past its validity window | Not enforceable by the engine — *no mitigation*; views share memory with the record block and will read garbage afterwards. Plugins must not retain views; this is a documented contract, not a checked one |
| Plugin reads record bytes and treats attacker-controlled payload as structured input | Contract, not enforcement: javadoc directs plugins to parse with strict codecs; wire buffers are read-only views |
| Plugin leaks a payload/tree past its record | Not enforced — *no mitigation*; documented validity window; retention reads garbage (memory-safe, silently wrong) |
| Failure messages embed payload content, then land in logs — or back in the produce client's `recordErrors` | Accepted residual risk, **documented**: `ValidationProblem` bounds (64 / 256 / 512), escapes (no log forging) and caps the fragments, but does not redact — what is in them is record content. Artifacts must synthesize messages (keyword + static description), never relay validator/decoder text. See [plugin-developer-guide](../docs/plugin-developer-guide.adoc) ("What a failure message may not contain") |
| A presence-aware plugin creates, rewrites or deletes a member (synthesize from `Null`, `Result.Clear` a present member) | By design — presence handling is the plugin's job; classpath ownership is the accepted risk |
| Hostile registry content exhausts compile-time resources (huge or deep-nesting documents) | **No mitigation** in this module — bounded compilation is the compiler's obligation (see the format modules' bounds); startup log records what was loaded |
| Pre-truncation validator peak (validator allocates more than `maxProblems` before the list is capped) | **No mitigation** — `maxProblems` bounds retention, not peak allocation; `maxProblems == 1` (the default) fail-fast bounds it |
| Cross-registry `ContentId` confusion (two Confluent-family registries mint the same id values) | **No mitigation** — typed ids namespace the id *kind*, not the registry instance |
| Two loaded compilers claim the same (raw type, tree type), or share a token name | Fail closed at configuration: startup fails naming both classes and code sources |
| A consumer reads the wrong artifact from an entry (wrong type, or a flavor recorded as failed) | Fail closed: permanent `RegistryContentException` naming the raw type and flavor — never a `ClassCastException`, never a silent pass |
| Oversized compressed batch exhausting retained memory | Bounded by `windowSize` reads-ahead plus the currently open batch; pair with the `manipulation-budget` reservation for a process-wide bound |

**Not a boundary:** no CPU accounting (compression work is unbounded; the budget bounds memory, not cycles).
**Not a boundary:** a registry-served schema that *compiles* is trusted to mean what it says — a valid but
attacker-chosen schema is still a valid schema. **Not a new boundary either:** a service could already load any
class on its classpath; the `ServiceInitializationContext` only exposes plugins the runtime has already
discovered.

## Architecture and decisions

- **Ported, not redesigned.** `BatchView`/`RecordView`/`BatchEdit`/`RecordEdit` and friends are ported from the
  Kroxylicious investigation (they keep the Kroxylicious Authors headers) — the wire format knowledge stays where
  it was already paid for.
- **Zero-copy views over owned memory.** Views slice the source `MemoryRecords`; nothing is copied until an edit
  requires it.
- **Byte-splicing encoder.** Unedited records are spliced between edited ones byte-identically — the fast path
  never re-encodes, and all-keep input is the identity function.
- **Bounded async window, ordered emission.** A record's transform starts only while fewer than `windowSize`
  transforms are outstanding for the batch; emission is per batch, in strict wire order. The assembly executor is
  the only thread that mutates driver state; completions marshal back onto it.
- **Fail-only driver.** Any record-transform failure completes the returned stage exceptionally; later completions
  are no-ops. Nothing partial is emitted.
- **Sealed outcomes.** `StepOutcome` and `TransformException` are `sealed`; the permitted sets are the frozen
  contract. Subclassing a case is additive; a third case is a major.
- **Sealed payload cases, validity in `Result`.** `Payload` is sealed over `Null` (absent), `Empty` (zero
  bytes), `Bytes` (bytes only), `SchemaTagged` (identity resolved, pre-parse), `Tree` (parsed, codec-tagged);
  validity and disposition never enter the `Payload` hierarchy; `Result.Clear` is the only non-failure
  non-success outcome — not attributed, no metric label, short-circuiting `Chain` — mapped kind-aware by
  `ApplyTo`.
- **The identity is typed and rides the payload end-to-end.** `schemaId()` reports a `SchemaId` — a
  value-semantic, namespaced identity (`ContentId`, `GlobalId32` for registry families; `FileSchemaId` for a
  schema attached by configuration, content-hash derived). The triple `schemaId()` / `rawSchemaType()` /
  `resolvedSchema()` is carried and replaced as one unit; the resolved schema is opaque to the SPI — the
  built-ins carry a schema entry whose own id equals the payload's.
- **Deframing is at the head; the identity rides the payload.** Steps behind the head never look at the
  framing; the boundary re-emits it through the carried codec.
- **Validation is parsing.** A parse-and-check artifact is a `PayloadParser` — one object owning parse and
  schema check; `ParseOptions` is the only channel in; problems are data, bounded and escaped, and a payload
  fault is never typed as a registry fault.
- **One model, below any framing family, above any format.** Confluent magic-byte ids and Apicurio
  ccompat/global-id ids are `SchemaId`s; the tree types name the ecosystem. Framing modules and format modules
  depend on this one; it depends on nothing in-repo.
- **Fetch-time compilation, never record time.** Entries are immutable; compilation happens once per loaded
  compiler; the per-flavor outcomes ride inside the entry (a flavor that fails to compile is recorded as failed).
- **One built-in step lives here, deliberately.** `SchemaValidation` needs nothing outside core under the
  carried-entry model — the entry rides the payload, and the tree-typed check
  (`PayloadValidatingParser#validate`) is all that runs; core must not depend on formats or registries, so the
  plugin cannot live anywhere else without breaking the dependency direction. Everything format-knowledgeable
  stays in the format modules; everything registry-knowledgeable in `manipulation-registry-confluent`; this
  module speaks only the carried entry.
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted (see the
  threat model); vetting and distribution are deployment concerns.
- **`HeaderView` lives here**, unified as the one header type for engine, record scope and payload scope — so
  neither SPI scope exposes kroxylicious header types.
- **Named services separate from both scopes** (`ServiceFactory`): resources with filter lifetime, created on the
  startup thread before steps configure, closed after steps close, in reverse creation order.

Dependency direction: depends on Kroxylicious's internal record model and `kroxylicious-api` only; it must not
depend on `manipulation-filter` or any plugin or format module.

## Using it

Read the package documentation (`records`, `spi.record`, `spi.payload`, `spi.error`, `spi.service`,
`schema.model`) — it is the contract. Build lifecycle: `configure` once at startup (throw to fail startup),
transform per invocation, `close` at shutdown. Threading: assembly thread invokes, sequentially per record;
transforms must be thread-safe and stateless per record. For codecs: implement `PayloadCodec`, run the conformance
kit from the test-jar, never shade the module. See the plugin-developer guide.

## See also

- [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) — the freeze policy and the japicmp gate
- [docs/plugin-developer-guide.adoc](../docs/plugin-developer-guide.adoc) — how to build a step
- [dev/upgrading-kroxylicious.md](../dev/upgrading-kroxylicious.md) — the `kroxylicious.version` pin
- `manipulation-sdk` — the member-target grammar plugins share
- `manipulation-registry-confluent` — the Confluent framing family: wire envelope, registry client and cache
- `manipulation-budget` — the byte-permit pool the filter uses with it
