# manipulation-spi

The plugin contracts: record-scope and payload-scope plugin interfaces, the shared failure model, and the
named-service contract. Covered by the SPI-compatibility policy (see the root README's SPI stability section).

## What this module does

`manipulation-spi` defines what a plugin is. A record-scope plugin implements `RecordTransformService` and is
invoked once per record; a payload-scope plugin implements `PayloadTransformService` and is invoked once per
record member (key, value or header) targeted by its step. Both return sealed outcome types; both signal failure
the same way: throw `PermanentTransformException` or `TemporaryTransformException` to categorise a failure;
anything else is treated as permanent; attribution and wrapping detail is unspecified. Named services (shared,
filter-scoped resources such as a registry client) are created through
`ServiceFactory` and handed to plugins through the initialization context. A service's `create` receives a
`ServiceInitializationContext` (valid only for that call, on the startup thread — do not retain it) exposing the
runtime's plugin registry; unknown names fail with an unchecked exception of unspecified type.

Javadoc is the contract. Consult the javadocs for the full contract (lifecycle, threading, failure
categorisation, validity windows, the zero-marshalling rule).

## Public API

**Public API, covered by the SPI-compatibility policy** — four packages:

| Package | Contents |
|---|---|
| `...spi.record` | `RecordTransformService` → `RecordTransform`; `StepInput`, `StepOutcome` (sealed: `StepEdit`), `StepFailure` (the fold-manufactured failure report, not an outcome), `RecordInitializationContext` |
| `...spi.payload` | `PayloadTransformService` → `PayloadTransform`; `Payload` (`schemaId()`, `rawSchemaType()`, `resolvedSchema()`, `framing()`, `framedBytes()`, `unframedBytes()`) with cases `Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree` / `Present` (transitional), `PayloadContext` (`writeFramed`), `PayloadCodec`, `CodecTag`, `PayloadInitializationContext`; `SchemaId`, `ContentId`, `GlobalId32`, `FileSchemaId` (the typed identity a payload carries end-to-end); `PayloadParser`, `ValidationProblem`, `ParseOptions` (the parse-and-check vocabulary); `Framing`, `FramedCodec` (the out-of-band framing descriptors a deframing step's codecs carry) |
| `...spi.error` | `TransformException` (sealed) and its `PermanentTransformException` / `TemporaryTransformException` cases — the categorisation channel; `SchemaConformanceException` — the permanent, payload-fault outcome of the parse-and-check channel; `ValidationException` — its sibling for business-domain rule violations (payload conforms to its schema, violates a configured rule) |
| `...spi.service` | `ServiceFactory` — the named-service contract; `ServiceInitializationContext` — what `create` receives (the runtime's plugin registry: `pluginInstance` / `pluginImplementationNames`) |

See [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) for the policy and the `api-compat`
japicmp gate.

The `test-jar` ships `PayloadCodecConformanceTest` (included alone, via `maven-jar-plugin` test-jar goal) — the
kit third-party codec developers run to prove their codec.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SPI-01 | Record scope: `RecordTransformService` → `RecordTransform` returning `CompletionStage<StepOutcome>`, sealed over `StepEdit`; failures travel exceptionally and are reported to later steps via `recover`. | `spi.record`; `StepOutcomeTest` |
| FR-SPI-02 | Payload scope: `PayloadTransformService` → `PayloadTransform` over a presence-aware `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree`; `Present` retained transitionally), completing with a `Result` (`Value` / `Problems` / `Clear`), with `PayloadCodec` and `CodecTag`. Parse-and-check vocabulary: `PayloadParser` (never throws for non-conformance; ≤ `options.maxProblems()` problems sorted by (locator, code); never `Result.Clear`), `ValidationProblem` (nulls rejected; control chars escaped as `\uXXXX`; truncated to 64 / 256 / 512), `ParseOptions` (`maxProblems` clamped to 1..10, negatives rejected; `formatLimits` defensive-copied, unmodifiable, `0` disables), `SchemaConformanceException` (capped, defensive-copy problem list; joined message). | `spi.payload`; `PayloadTransformServiceTest`, `ValidationProblemTest`, `ParseOptionsTest`, `ResultTest`, `SchemaConformanceExceptionTest` |
| FR-SPI-03 | `Payload` reuses a carried tree iff codec class `==`, `schemaKey` equal, tree type matches; else encode once and re-parse; writes encode lazily, at most once. | `Payload#as`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| FR-SPI-04 | `PayloadContext` exposes topic, partition (boxed), subject and accumulated headers in a managed pipeline; null/empty out-of-band (`PayloadContext.simple()`). | `PayloadContext`; `nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline` |
| FR-SPI-05 | `TransformException` sealed over `PermanentTransformException` / `TemporaryTransformException`; `SchemaConformanceException` is a permanent, payload-fault outcome of the parse-and-check channel (never a registry fault); `ValidationException` is its sibling for business-domain rule violations — same capped, defensive-copied `ValidationProblem` list, distinguished by type, never by message text. | `spi.error` |
| FR-SPI-06 | Initialization contexts offer `pluginInstance` and `serviceClient`; the service creation context offers `pluginInstance` and `pluginImplementationNames` instead — a service is not a step, so no `serviceClient`. | `RecordInitializationContext`, `PayloadInitializationContext`, `ServiceInitializationContext` |
| FR-SPI-07 | The test-jar ships `PayloadCodecConformanceTest`; `manipulation-sdk` ships the shared `RecordMemberTarget` grammar. | `pom.xml`; `RecordMemberTarget` |
| NFR-COMPAT-01 | Additive-only evolution within a major from the freezing release; japicmp gate breaks the build otherwise, 0.x included.[^gate] | `pom.xml`; `docs/spi-compatibility.adoc#what-the-gate-checks` |
| NFR-COMPAT-02 | CI resolves the baseline via `etc/resolve-api-compat-reference-version.sh`; inert with no release, failing if a release exists but cannot be resolved. **Disabled in CI until the freezing release is tagged and published.**[^gate] | `.github/workflows/ci.yml` |
| NFR-COMPAT-03 | Sealed `StepOutcome` (`StepEdit` only), `TransformException`, `Payload` (`Null` / `Empty` / `Bytes` / `SchemaTagged` / `Tree` / `Present`) and `Result` (`Value` / `Problems` / `Clear`) fixed per SPI major; `CodecTag` shape frozen; javadoc is the contract. | `docs/spi-compatibility.adoc#policy-at-a-glance` |
| NFR-DEP-02 | `kroxylicious-api` / `kroxylicious-identity-api` `provided`; `manipulation-records` keeps the internal-model coupling and re-exposes `kroxylicious-api` at normal scope. | `pom.xml`; `dev/upgrading-kroxylicious.md#where-the-binding-lives` |
| NFR-DEP-03 | Codec classes and SPI packages are never shaded/relocated (the `CodecTag` identifies a codec by `Class`; relocation silently deopts every tag check). | `spi.payload.package-info` ("Shading") |

Collaborates on: FR-PIPE-04…06 (the pipeline calls into these types), NFR-BUILD-01, NFR-BUILD-02.

[^gate]: Corrected wording: NFR-COMPAT-01/02 said the gate runs in CI from the first release. Because the freeze
    is now designated separately rather than tied to a version, the `api-compat-reference` CI job is disabled until
    the freezing release is published (`dev/adrs/0008-spi-compatibility-gate-and-freezing-release.md`). The gate
    can still be run locally with `-Dapi.compat.reference.version`.

## Threat model

**Trusted:** the proxy runtime that loads and invokes plugins, the Proxy User's plugin selection — and plugins,
first- and third-party, anywhere on the classpath (the Proxy User owns the classpath; that ownership is the
project's accepted top-level risk, see Architecture and decisions). **Untrusted:** the record bytes plugins are
handed, and any data sourced from them.

| Threat | Mitigation |
|---|---|
| Plugin reads record bytes and treats attacker-controlled payload as structured input | Contract, not enforcement: javadoc directs plugins to parse with strict codecs; wire buffers are read-only views |
| Plugin leaks a payload/tree past its record | Not enforced — *no mitigation*; documented validity window; retention reads garbage (memory-safe, silently wrong) |
| Failure messages embed payload content, then land in logs — or back in the produce client's `recordErrors` | Accepted residual risk, **documented**: `ValidationProblem` bounds (64 / 256 / 512), escapes (no log forging) and caps the fragments, but does not redact — what is in them is record content. Artifacts must synthesize messages (keyword + static description), never relay validator/decoder text; the bounded RFC 6901 `locator` (property names) is the irreducible payload-derived surface. See [plugin-developer-guide](../docs/plugin-developer-guide.adoc) ("What a failure message may not contain") |
| A presence-aware plugin creates, rewrites or deletes a member (synthesize from `Null`, `Result.Clear` a present member) | By design — presence handling is the plugin's job; classpath ownership is the accepted risk (see Architecture and decisions) |

**Not a boundary:** plugins can do anything to the records they are handed (that is their purpose). The SPI's job
is to keep the *engine's* invariants (offsets, producer state) unrepresentable in a plugin's edit surface.
**Not a new boundary either:** a service could already load any class on its classpath; the `ServiceInitializationContext`
only exposes plugins the runtime has already discovered, and configuration bound for enumerated plugins is Proxy
User input parsed by the same trusted proxy parser as the rest of the filter config — a bad binding fails
startup, never a record path.

## Architecture and decisions

- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted; vetting,
  signing and distribution are deployment concerns, this module has no opinion. Untrusted inputs (record bytes,
  registry responses, schema text) keep their existing bounds. The same statement lives in `manipulation-filter`'s
  and `manipulation-plugins`' architecture notes.
- **Bugs are not adversaries.** A throwing step maps to a permanent, step-attributed failure; the
  permanent↔temporary category channel is preserved verbatim by the machinery (a plugin that throws the wrong
  case gets the wrong client-visible outcome by its own choice); a misbehaving pipeline can stall its own
  partition — bounded by `windowSize` and the budget — but never the proxy. That is engineering behaviour with
  tests, not a threat mitigation.
- **Two scopes, deliberately asymmetric.** Payload steps are reusable across key/value/headers; only `ApplyTo`
  crosses the seam, one level deep, keeping configuration flat.
- **Sealed outcomes.** `StepOutcome` and `TransformException` are `sealed`; the permitted sets are the frozen
  contract (`StepOutcome` over `StepEdit` alone; `StepFailure` is a report, not an outcome — failures signal
  exceptionally). Subclassing a case is additive; a third case is a major.
- **Sealed payload cases, validity in `Result`.** `Payload` is sealed over `Null` (absent member), `Empty`
  (zero bytes), `Bytes` (bytes only), `SchemaTagged` (identity resolved, pre-parse), `Tree` (parsed, codec-tagged;
  `Present` retained transitionally over the same two shapes), complete by construction;
  `PayloadTransform#apply` completes with a `Result` (`Value` / `Problems` / `Clear`). Presence is structure, never a case of `Result`; validity and
  disposition never enter the `Payload` hierarchy. `Result.Clear` is the only non-failure non-success outcome —
  not attributed, no metric label, short-circuiting `Chain` — mapped kind-aware by `ApplyTo`.
- **The identity is typed and rides the payload end-to-end.** `schemaId()` reports a `SchemaId` — a value-semantic,
  namespaced identity (`ContentId`, `GlobalId32` for registry families; `FileSchemaId(rawSchemaType, sha256Hex)`
  for a schema attached by configuration, content-hash derived). The triple
  `schemaId()` / `rawSchemaType()` / `resolvedSchema()` is carried and replaced as one unit; the resolved schema is
  opaque to the SPI — the built-ins carry a schema entry whose own id equals the payload's. Typed ids are minted
  at the resolution seam, never per record; frames and headers carry the wire primitive.
- **Validation is parsing.** A parse-and-check artifact is a `PayloadParser` — one object owning parse and
  schema check — so the format modules' compilers produce it rather than a separate conformance class.
  `ParseOptions` is the only channel in (`maxProblems`, namespaced `formatLimits`); problems are data
  (`ValidationProblem`), bounded and escaped, never metric labels, and a payload fault is never typed as a
  registry fault (`SchemaConformanceException` extends `PermanentTransformException`).
- **`Payload` tree ownership.** `read` may return the carried tree (ownership passes to the caller, the payload
  is spent on `write`); reference-identical return = "no change". This is the zero-marshalling rule's teeth.
- **Deframing is at the head; the identity rides the payload.** A deframed member is an unframed
  payload whose `schemaId()` carries the identity the framing attested, and — for out-of-band
  (header-carried) framing — a `Framing` descriptor via `framing()`, derived from the framing-aware
  codec that produced the tree (so it survives edits). `unframedBytes()` hands a format parser the
  bytes it wants (the member minus its prefix; the member itself for header and unframed framing);
  `framedBytes()` hands the wire form. An unedited deframed payload serves its original buffer verbatim.
  Steps behind the head never look at the framing; the boundary re-emits it through the carried codec.
  The deprecated `schemaKey()` reports the carrying codec's tag verbatim (typed ids where the codec tags them).
- **Class-typed `CodecTag`.** `(Class<? extends PayloadCodec<?>>, @Nullable Object schemaKey)` — identity without
  a namespace convention; `schemaKey` is value-semantic and codec-chosen (registry id for framed codecs). A shaded
  duplicate codec is a *different* class — every tag check silently deopts to re-encode+parse (never corruption);
  the class is the identity, so SPI-visible modules must never be shaded (see the package docs).
- **Identity crosses the seam once.** `Subject` (`io.kroxylicious.identity.Subject`) is the only non-project type
  the contracts reference; nothing else from Kroxylicious crosses the seam.
- **Error model in its own package** so neither scope imports the other to name a failure type; both and the
  machinery agree on the categorisation channel. `HeaderView` (records module) likewise keeps headers kroxylicious-free.
- **Named services separate from both scopes** (`ServiceFactory`): resources with filter lifetime, created on the
  startup thread before steps configure, closed after steps close, in reverse creation order. `create` receives a
  `ServiceInitializationContext` delegating to the runtime's plugin registry (`pluginInstance` /
  `pluginImplementationNames`), so a service that enumerates plugins by type — rather than being named in the
  Proxy User's own YAML — reaches the registry through the runtime and never runs its own `ServiceLoader`;
  the registry binds nothing, so an enumerated plugin's configuration always flows from a YAML declaring site.

## Using it

Read the package documentation (`spi.record`, `spi.payload`, `spi.error`, `spi.service`) — it is the contract.
Build lifecycle: `configure` once at startup (throw to fail startup), transform per invocation, `close` at shutdown.
Threading: assembly thread invokes, sequentially per record; different records may run concurrently — transforms
must be thread-safe and stateless per record. For codecs: implement `PayloadCodec`, run the conformance kit,
never shade the module. See the plugin-developer guide.

## See also

- [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) — the freeze policy and the japicmp gate
- [docs/plugin-developer-guide.adoc](../docs/plugin-developer-guide.adoc) — how to write a step
- [dev/upgrading-kroxylicious.md](../dev/upgrading-kroxylicious.md) — the `kroxylicious.version` pin
- `manipulation-sdk` — the member-target grammar plugins share
