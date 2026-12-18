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
`ServiceFactory` and handed to plugins through the initialization context.

Javadoc is the contract. Consult the javadocs for the full contract (lifecycle, threading, failure
categorisation, validity windows, the zero-marshalling rule).

## Public API

**Public API, covered by the SPI-compatibility policy** — four packages:

| Package | Contents |
|---|---|
| `...spi.record` | `RecordTransformService` → `RecordTransform`; `StageInput`, `StepOutcome` (sealed: `StepEdit`), `StepFailure` (the fold-manufactured failure report, not an outcome), `TransformInitializationContext` |
| `...spi.payload` | `PayloadTransformService` → `PayloadTransform`; `Payload`, `PayloadContext`, `PayloadCodec`, `CodecTag`, `PayloadInitializationContext` |
| `...spi.error` | `TransformException` (sealed) and its `PermanentTransformException` / `TemporaryTransformException` cases — the categorisation channel |
| `...spi.service` | `ServiceFactory` — the named-service contract |

See [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) for the policy and the `api-compat`
japicmp gate.

The `test-jar` ships `PayloadCodecConformanceTest` (included alone, via `maven-jar-plugin` test-jar goal) — the
kit third-party codec developers run to prove their codec.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SPI-01 | Record scope: `RecordTransformService` → `RecordTransform` returning `CompletionStage<StepOutcome>`, sealed over `StepEdit`; failures travel exceptionally and are reported to later steps via `recover`. | `spi.record`; `StepOutcomeTest` |
| FR-SPI-02 | Payload scope: `PayloadTransformService` → `PayloadTransform` over a bytes- or tree-backed `Payload`, with `PayloadCodec` and `CodecTag`. | `spi.payload`; `PayloadTransformServiceTest` |
| FR-SPI-03 | `Payload` reuses a carried tree iff codec class `==`, `schemaKey` equal, tree type matches; else encode once and re-parse; writes encode lazily, at most once. | `Payload#as`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| FR-SPI-04 | `PayloadContext` exposes topic, partition (boxed), subject and accumulated headers in a managed pipeline; null/empty out-of-band (`PayloadContext.simple()`). | `PayloadContext`; `nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline` |
| FR-SPI-05 | `TransformException` sealed over `PermanentTransformException` / `TemporaryTransformException`. | `spi.error` |
| FR-SPI-06 | Initialization contexts offer `pluginInstance` and `serviceClient`. | `TransformInitializationContext`, `PayloadInitializationContext` |
| FR-SPI-07 | The test-jar ships `PayloadCodecConformanceTest`; `manipulation-sdk` ships the shared `RecordMemberTarget` grammar. | `pom.xml`; `RecordMemberTarget` |
| NFR-COMPAT-01 | Additive-only evolution within a major from the freezing release; japicmp gate breaks the build otherwise, 0.x included.[^gate] | `pom.xml`; `docs/spi-compatibility.adoc#what-the-gate-checks` |
| NFR-COMPAT-02 | CI resolves the baseline via `etc/resolve-api-compat-reference-version.sh`; inert with no release, failing if a release exists but cannot be resolved. **Disabled in CI until the freezing release is tagged and published.**[^gate] | `.github/workflows/ci.yml` |
| NFR-COMPAT-03 | Sealed `StepOutcome` (`StepEdit` only) and `TransformException` fixed per SPI major; `CodecTag` shape frozen; javadoc is the contract. | `docs/spi-compatibility.adoc#policy-at-a-glance` |
| NFR-DEP-02 | `kroxylicious-api` / `kroxylicious-identity-api` `provided`; `manipulation-records` keeps the internal-model coupling and re-exposes `kroxylicious-api` at normal scope. | `pom.xml`; `dev/upgrading-kroxylicious.md#where-the-binding-lives` |
| NFR-DEP-03 | Codec classes and SPI packages are never shaded/relocated (the `CodecTag` identifies a codec by `Class`; relocation silently deopts every tag check). | `spi.payload.package-info` ("Shading") |

Collaborates on: FR-PIPE-04…06 (the pipeline calls into these types), NFR-BUILD-01, NFR-BUILD-02.

[^gate]: Corrected wording: NFR-COMPAT-01/02 said the gate runs in CI from the first release. Because the freeze
    is now designated separately rather than tied to a version, the `api-compat-reference` CI job is disabled until
    the freezing release is published (`dev/adrs/0008-spi-compatibility-gate-and-freezing-release.md`). The gate
    can still be run locally with `-Dapi.compat.reference.version`.

## Threat model

**Trusted:** the proxy runtime that loads and invokes plugins; the Proxy User's plugin selection. **Semi-trusted:**
plugin jars — they run in-process with the full JVM's privileges; the SPI cannot contain a malicious or merely
buggy plugin. Vetting and signing are deployment concerns, this module has no opinion. **Untrusted:** the record
bytes plugins are handed, and any data sourced from them.

| Threat | Mitigation |
|---|---|
| Plugin reads record bytes and treats attacker-controlled payload as structured input | Contract, not enforcement: javadoc directs plugins to parse with strict codecs; wire buffers are read-only views |
| Plugin leaks a payload/tree past its record | Not enforced — *no mitigation*; documented validity window; retention reads garbage (memory-safe, silently wrong) |
| Plugin blocks the assembly thread | Contract: transforms must return a stage and may complete on any thread; violations stall the partition, not the proxy (bounded by `windowSize` and the budget) |
| Plugin fails with a miscategorised error (permanent↔temporary) | The category channel is preserved verbatim by the machinery; a plugin that throws the wrong case gets the wrong client-visible outcome by its own choice |
| Plugin is a polymorphic bomb at class-init (static initializers) | No mitigation — plugin discovery is the proxy's; class loading happens at configure time |
| Third party shades SPI packages into their jar | Documented loudly: tag identity is class identity; shading deopts every reuse check (never corrupts); conformance kit cannot detect it — the rule is social |
| Failure messages embed payload bytes, then land in logs | Not in scope here — plugins own their messages; see the plugin-developer guide (failures may surface to clients via `recordErrors`) |

**Not a boundary:** plugins can do anything to the records they are handed (that is their purpose). The SPI's job
is to keep the *engine's* invariants (offsets, producer state) unrepresentable in a plugin's edit surface.

## Architecture and decisions

- **Two scopes, deliberately asymmetric.** Payload steps are reusable across key/value/headers; only `ApplyTo`
  crosses the seam, one level deep, keeping configuration flat.
- **Sealed outcomes.** `StepOutcome` and `TransformException` are `sealed`; the permitted sets are the frozen
  contract (`StepOutcome` over `StepEdit` alone; `StepFailure` is a report, not an outcome — failures signal
  exceptionally). Subclassing a case is additive; a third case is a major.
- **`Payload` tree ownership.** `read` may return the carried tree (ownership passes to the caller, the payload
  is spent on `write`); reference-identical return = "no change". This is the zero-marshalling rule's teeth.
- **Class-typed `CodecTag`.** `(Class<? extends PayloadCodec<?>>, @Nullable Object schemaKey)` — identity without
  a namespace convention; `schemaKey` is value-semantic and codec-chosen (registry id for framed codecs).
- **Identity crosses the seam once.** `Subject` (`io.kroxylicious.identity.Subject`) is the only non-project type
  the contracts reference; nothing else from Kroxylicious crosses the seam.
- **Error model in its own package** so neither scope imports the other to name a failure type; both and the
  machinery agree on the categorisation channel. `HeaderView` (records module) likewise keeps headers kroxylicious-free.
- **Named services separate from both scopes** (`ServiceFactory`): resources with filter lifetime, created on the
  startup thread before steps configure, closed after steps close, in reverse creation order.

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
