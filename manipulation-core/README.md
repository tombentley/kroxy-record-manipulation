# manipulation-core

The layer every other module builds on: the record views and edit model, the plugin SPIs, the schema model and
the path-selection library — one module, nothing in-repo beneath it. The wire engine lives in `manipulation-filter`.

## What this module does

`manipulation-core` defines the record vocabulary the proxy manipulates — zero-copy views (`BatchView`, `RecordView`)
and the edit model (`RecordEdit`, `BatchEdit`) — defines what a plugin is: record-scope (`RecordTransformService`,
once per record) and payload-scope (`PayloadTransformService`, once per member) steps, both returning sealed outcome
types and signalling failure the same way, plus the named-service contract (`ServiceFactory`) for filter-scoped
resources. It also carries the schema model a registry serves (`SchemaCompiler`, `SchemaEntry`, the shared failure
types in `core.error`) and the format-agnostic path-selection library (`core.path`): the compiled selector grammar,
the RFC 6901 locator and the `Match` API every path-based feature consumes. It is usable directly as a library,
independent of the filter. The ported files retain the Kroxylicious Authors copyright headers
(see `CONTRIBUTING.md` and `etc/license-kroxylicious.txt`).

## Public API

**Public API, covered by the SPI-compatibility policy** — all of `io.github.tombentley.kroxylicious.manipulation.core.**`:
`core.record` (the views and edit model that appear in the plugin contracts, the record-scope contract, the outcome
types), `core.payload` (the payload-scope contract), `core.error` (the failure model both scopes share),
`core.schema` (the shared model a registry serves), `core.service` (the named-service contract, `ServiceFactory`)
and `core.path` (the path-selection library — plugin-facing by audience).
Once the freezing release is cut, evolution is
additive-only within a major line and the `api-compat` japicmp gate enforces it in CI. See
[manipulation-docs/spi-compatibility.adoc](../manipulation-docs/spi-compatibility.adoc) ("policy at a glance").

**Internal to this project; deliberately unfrozen, never covered** — the
`io.github.tombentley.kroxylicious.manipulation.core.internal` package: public only to cross the module
boundary into the wire engine in `manipulation-filter` — never plugin-facing, never covered, plugins must not
import it (the plugin build enforces this, and so should plugins built outside this repository). Members of
covered types that expose `core.internal` types are internal machinery likewise.

**Not covered, and not here** — the wire engine (bounded-window driver and byte-splicing encoder) lives in
`manipulation-filter` (`manipulation.filter.engine`); it contains host-only machinery, not plugin contracts.

The module depends directly on Kroxylicious's **internal** record model
(`io.kroxylicious.kafka.common.record.internal.*`), which carries no stability promise; the pinned
`kroxylicious.version` must match the Kroxylicious deployment you run. The vendored Kroxylicious record model is
re-exposed here at normal (compile) scope — it is the seam the covered packages avoid re-exposing.

Javadoc is the contract — see the package documentation (`core.record`, `core.payload`, `core.schema`,
`core.path`) for
the shape of use; unspecified behaviour is unspecified on purpose.

## Requirements

Requirements localised from the requirements document (IDs stable). Evidence cites classes and tests in this module unless stated.

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SPI-01 | Record scope: `RecordTransformService` → `RecordTransform` returning `CompletionStage<StepOutcome>`, sealed over `StepEdit`; failures travel exceptionally and are reported to later steps via `recover`. | `core.record`; `StepOutcomeTest` |
| FR-SPI-02 | Payload scope: `PayloadTransformService` → `PayloadTransform` over a presence-aware `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree`), completing with a `Result` (`Value` / `Problems` / `Clear`), with `PayloadCodec` and `CodecTag`. Parse-and-check vocabulary: `PayloadParser`, `PayloadValidatingParser` (the tree-typed check), `ValidationProblem`, `ParseOptions`, `SchemaConformanceException`. | `core.payload`; `PayloadTransformServiceTest`, `ValidationProblemTest`, `ParseOptionsTest`, `ResultTest`, `SchemaConformanceExceptionTest` |
| FR-SPI-03 | `Payload` reuses a carried tree iff codec class `==`, `schemaKey` equal, tree type matches; else encode once and re-parse; writes encode lazily, at most once. | `Payload#as`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| FR-SPI-04 | `PayloadContext` exposes topic, partition (boxed), subject and accumulated headers in a managed pipeline; null/empty out-of-band (`PayloadContext.simple()`). | `PayloadContext`; `nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline` |
| FR-SPI-05 | `TransformException` sealed over `PermanentTransformException` / `TemporaryTransformException`; `SchemaConformanceException` is a permanent, payload-fault outcome of the parse-and-check channel; `ValidationException` is its sibling for business-domain rule violations — same capped, defensive-copied `ValidationProblem` list, distinguished by type, never by message text. | `core.error` |
| FR-SPI-06 | Initialization contexts offer `pluginInstance` and `serviceClient`; the service creation context offers `pluginInstance` and `pluginImplementationNames` instead — a service is not a step, so no `serviceClient`. | `RecordInitializationContext`, `PayloadInitializationContext`, `ServiceInitializationContext` |
| FR-SPI-07 | The test-jar ships `PayloadCodecConformanceTest`; `manipulation-steps` ships the shared `RecordMemberTarget` grammar. | `pom.xml`; `RecordMemberTarget` (`manipulation-steps`) |
| FR-SR-07 | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; duplicate (raw type, tree type) capability fails configuration naming both classes and code sources; token names unique across loaded compilers (enforced separately). | `SchemaCompiler`, `SchemaCompilers`; `SchemaCompilersTest` |
| FR-SR-03 | Content failures are permanent (`RegistryContentException`), transport failures temporary (`RegistryUnavailableException`), 404 permanent-but-own-type (`SchemaNotFoundException`); categorisation never diverges between client, plugin and consumers. | `core.error` package; `SchemaExceptionsTest` |
| NFR-PERF-03 | Views are zero-copy and valid only during one invocation; unchanged members are not re-encoded. | `BatchView`, `RecordView`, `ResolvedRecord` |
| NFR-COMPAT-01 | From the freezing release, the covered packages evolve additively within a major; the `api-compat` japicmp gate breaks the build on binary incompatibility or semver violation, 0.x included. The gate is disabled in CI until the freezing release is published.[^gate] | `pom.xml`; `manipulation-docs/spi-compatibility.adoc#what-the-gate-checks` |
| NFR-COMPAT-02 | CI resolves the baseline via `etc/resolve-api-compat-reference-version.sh`; inert with no release, failing if a release exists but cannot be resolved. **Disabled in CI until the freezing release is tagged and published.**[^gate] | `.github/workflows/ci.yml` |
| NFR-COMPAT-03 | Sealed `StepOutcome` (`StepEdit` only), `TransformException`, `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree`) and `Result` (`Value` / `Problems` / `Clear`) fixed per SPI major; `CodecTag` shape frozen; javadoc is the contract. | `manipulation-docs/spi-compatibility.adoc#policy-at-a-glance` |
| NFR-DEP-02 | `kroxylicious-identity-api` `provided`; `kroxylicious-api` re-exposed at normal scope. | `pom.xml`; `dev/upgrading-kroxylicious.md#where-the-binding-lives` |
| NFR-DEP-03 | Codec classes and SPI packages are never shaded/relocated (the `CodecTag` identifies a codec by `Class`; relocation silently deopts every tag check). | `core.payload.package-info` ("Shading") |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — a compiler that fetches a remote `$ref` is broken, not helpful. Contract obligation; enforcement lives in the format modules. | `SchemaCompiler` javadoc |
| UC-3 (collaborates) | Registry-framed, schema-conformant validation; end-to-end evidence lives in `manipulation-it`. | `manipulation-steps` owns the step; `SchemaValidationIT` (`manipulation-it`) |

`core.path` owns **no requirement IDs**. It is the selection library the path-based features are specified against:
the masking, field-encryption and domain-validation plans cite its grammar, locator and `Match` contract rather than
restating them. Do not mint IDs for grammar behaviour here — the requirements document has no requirements allocated
to it.

Collaborates on: FR-ENG-01…04, FR-BATCH-01, FR-PIPE-07 and FR-RES-03 (the wire engine owns these; it lives in
`manipulation-filter` and consumes `BatchEdit`, `RecordEdit` and the views from here), FR-PIPE-01…06 (the
record-axis pipeline lives in `manipulation-filter`), FR-ERR-05 (decode/engine failures surface as
unattributable failures → `fail`; the engine raises `DecompressionLimitException` and the filter maps it),
NFR-SAFE-01 (fail closed), NFR-DEP-01.

[^gate]: Corrected wording: NFR-COMPAT-01/02 said the gate runs in CI from the first release. Because the freeze
    is now designated separately rather than tied to a version, the `api-compat-reference` CI job is disabled until
    the freezing release is published (`dev/adrs/0008-spi-compatibility-gate-and-freezing-release.md`). The gate
    can still be run locally with `-Dapi.compat.reference.version`.


## Threat model

**Trusted:** the owning framework's assembly thread and its executor; plugins invoked through the engine, within
their validity window; the Proxy User (classpath ownership) — plugins, first- and third-party, anywhere on the
classpath, are classed trusted; that ownership is the project's accepted top-level risk. **Untrusted:** the
record bytes on the wire, the Kafka clients that produced them, the brokers that store them — and every response
the schema registry produces, including the schema documents, until parsed and bounded (for `core.path`,
attacker-influenced configuration reaches the grammar only through a trusted plugin's own config binding).

| Threat | Mitigation |
|---|---|
| Record mutation breaking transactional/offset invariants | Offsets, producer id/epoch, base sequence, transactional flag, leader epoch are not editable; control batches copied verbatim |
| Plugin writes through a read-only view | Views are read-only; `put`/`compact` throw `ReadOnlyBufferException` |
| Plugin retains a view past its validity window | Not enforceable by the engine — *no mitigation*; views share memory with the record block and will read garbage afterwards. Plugins must not retain views; this is a documented contract, not a checked one |
| Plugin reads record bytes and treats attacker-controlled payload as structured input | Contract, not enforcement: javadoc directs plugins to parse with strict codecs; wire buffers are read-only views |
| Plugin leaks a payload/tree past its record | Not enforced — *no mitigation*; documented validity window; retention reads garbage (memory-safe, silently wrong) |
| Failure messages embed payload content, then land in logs — or back in the produce client's `recordErrors` | Accepted residual risk, **documented**: `ValidationProblem` bounds (64 / 256 / 512), escapes (no log forging) and caps the fragments, but does not redact — what is in them is record content. Artifacts must synthesize messages (keyword + static description), never relay validator/decoder text. See [plugin-developer-guide](../manipulation-docs/plugin-developer-guide.adoc) ("What a failure message may not contain") |
| A presence-aware plugin creates, rewrites or deletes a member (synthesize from `Null`, `Result.Clear` a present member) | By design — presence handling is the plugin's job; classpath ownership is the accepted risk |
| Hostile registry content exhausts compile-time resources (huge or deep-nesting documents) | **No mitigation** in this module — bounded compilation is the compiler's obligation (see the format modules' bounds); startup log records what was loaded |
| Pre-truncation validator peak (validator allocates more than `maxProblems` before the list is capped) | **No mitigation** — `maxProblems` bounds retention, not peak allocation; `maxProblems == 1` (the default) fail-fast bounds it |
| Cross-registry `ContentId` confusion (two Confluent-family registries mint the same id values) | **No mitigation** — typed ids namespace the id *kind*, not the registry instance |
| Two loaded compilers claim the same (raw type, tree type), or share a token name | Fail closed at configuration: startup fails naming both classes and code sources |
| A consumer reads the wrong artifact from an entry (wrong type, or a flavor recorded as failed) | Fail closed: permanent `RegistryContentException` naming the raw type and flavor — never a `ClassCastException`, never a silent pass |
| Pathological selector config (huge trees × deep-scan entries) | No mitigation in `core.path` — O(nodes) per entry, depth-capped; entry-list caps are the plugin plans' concern (documented, accepted) |
| Deep nesting in record bytes (parser exhaustion) | `DepthGuard.MAX_DEPTH` (1024) enforced by every binding's walk via `DepthGuard.check`; Protobuf additionally relies on the wire parser's nesting cap before the walk runs |
| Locator content injection (control characters in keys/names land in logs and problem reports) | The locator is unbounded and raw by contract — escaping/truncation is the sink's job (`ValidationProblem` bounds locators at 256 with `…`); `core.path` never renders locators to logs |
| `#` field-number segments smuggled into config for a format that would misread them | `#` rejected at compile time anywhere in the input, in both selector and pointer modes |
| Selector grammar DoS via adversarial input strings | Hand-rolled, linear-time parser; no regex anywhere; bounded by input length |
| Walking a tree that cycles or is hostile-shaped | Walk is the binding's obligation; the depth guard stops container descent at 1024 everywhere identically |

**Not a boundary:** no CPU accounting (compression work is unbounded; the budget bounds memory, not cycles).
**Not a boundary:** no sandboxing of plugins and no trust boundary between `core.path` and its caller — a plugin
may call the grammar with any selector it likes, to the same extent it is free to do anything else in-process.
**Not a boundary:** a registry-served schema that *compiles* is trusted to mean what it says — a valid but
attacker-chosen schema is still a valid schema. **Not a new boundary either:** a service could already load any
class on its classpath; the `ServiceInitializationContext` only exposes plugins the runtime has already
discovered.

## Architecture and decisions

- **Ported, not redesigned.** `BatchView`/`RecordView`/`BatchEdit`/`RecordEdit` and friends are ported from the
  Kroxylicious investigation (they keep the Kroxylicious Authors headers) — the wire format knowledge stays where
  it was already paid for. The engine that operates the model (the bounded-window driver and the byte-splicing
  encoder) lives in `manipulation-filter` (`manipulation.filter.engine`), ported the same way; the shared internals
  both sides need sit in this module's `core.internal` package (internal, never covered).
- **Zero-copy views over owned memory.** Views slice the source `MemoryRecords`; nothing is copied until an edit
  requires it.
- **The engine is host-only and lives elsewhere.** The byte-splicing encoder, the bounded async window and the
  fail-only driver — the mechanics that turn an edit into new batches — are `manipulation-filter`'s
  (`manipulation.filter.engine`); see its README. This module contributes the model those mechanics read:
  views, edits, resolved records.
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
- **No plugins live here.** The `SchemaValidation` conformance step lives in `manipulation-steps` under the
  plugin aggregator; core must not depend on formats or registries, and plugins must not depend on core
  internals. Everything format-knowledgeable stays in the format modules; everything
  registry-knowledgeable in `manipulation-registry-confluent`; this module speaks only the carried entry.
- **`core.path` is format-free.** It depends on nothing but the JDK; a format binding depends on it plus one
  format; a feature plugin depends on the binding. One grammar, two spellings (the `$`-rooted selector, and an
  RFC 6901 pointer — every locator it produces is accepted back as a selector); locators unbounded (escaping is
  the sink's job); the depth cap fixed at 1024; `PositionPredicate` an unshipped internal seam; `#` reserved
  everywhere. Programs are compiled once at configuration time, shared, immutable and thread-safe; there is no
  discovery and no caching across records.
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted (see the
  threat model); vetting and distribution are deployment concerns.
- **`HeaderView` lives here**, unified as the one header type for engine, record scope and payload scope — so
  neither SPI scope exposes kroxylicious header types.
- **Named services separate from both scopes** (`ServiceFactory`): resources with filter lifetime, created on the
  startup thread before steps configure, closed after steps close, in reverse creation order.

Dependency direction: depends on Kroxylicious's internal record model and `kroxylicious-api` only; `core.path`
depends on nothing (the JDK alone). It must not depend on `manipulation-filter` or any plugin or format module.

## Using it

Read the package documentation (`core.record`, `core.payload`, `core.error`, `core.service`,
`core.schema`, `core.path`) — it is the contract. Build lifecycle: `configure` once at startup (throw to fail startup),
transform per invocation, `close` at shutdown. Threading: assembly thread invokes, sequentially per record;
transforms must be thread-safe and stateless per record. For codecs: implement `PayloadCodec`, run the conformance
kit from the test-jar, never shade the module. For paths: `PathProgram.compile(String)` at configuration time,
`Match` per position, locators unbounded. See the plugin-developer guide.

## See also

- [manipulation-docs/spi-compatibility.adoc](../manipulation-docs/spi-compatibility.adoc) — the freeze policy and the japicmp gate
- [manipulation-docs/plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc) — how to build a step
- [dev/upgrading-kroxylicious.md](../dev/upgrading-kroxylicious.md) — the `kroxylicious.version` pin
- `manipulation-steps` — the general-purpose plugins (including `SchemaValidation` and `RecordMemberTarget`)
- `manipulation-registry-confluent` — the Confluent framing family: wire envelope, registry client and cache
- [manipulation-docs/plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc#path-selection) — the selector's role in plugin configuration
- `dev/adrs/0024-path-selection-static-subset-rfc-6901-locators.md`, `dev/adrs/0025-path-core-internal-library-with-bindings.md` — the durable decisions behind `core.path`
