# manipulation-spi

The plugin contracts: record-scope and payload-scope plugin interfaces, the shared failure model, and the
named-service contract. The frozen API surface of the project.

## What this module does

`manipulation-spi` defines what a plugin is. A record-scope plugin implements `RecordTransformService` and is
invoked once per record; a payload-scope plugin implements `PayloadTransformService` and is invoked once per
record member (key, value or header) targeted by its step. Both return sealed outcome types; both signal failure
the same way. Named services (shared, filter-scoped resources such as a registry client) are created through
`ServiceFactory` and handed to plugins through the initialization context.

Javadoc is the contract: the four packages carry the full caller-side semantics (lifecycle, threading, failure
categorisation, validity windows, the zero-marshalling rule). This README points at it rather than restating it.

## Public API

**Public, frozen API** — four packages, covered by the SPI-compatibility policy:

| Package | Contents |
|---|---|
| `...spi.record` | `RecordTransformService` → `RecordTransform`; `StageInput`, `StepOutcome` (sealed: `StepEdit`/`StepFailure`), `TransformInitializationContext` |
| `...spi.payload` | `PayloadTransformService` → `PayloadTransform`; `Payload`, `PayloadContext`, `PayloadCodec`, `CodecTag`, `PayloadInitializationContext` |
| `...spi.error` | `TransformException` (sealed) and its `PermanentTransformException` / `TemporaryTransformException` cases — the categorisation channel |
| `...spi.service` | `ServiceFactory` — the named-service contract |

From the first release (`0.1.0`), these packages evolve **additively** within a major line; `StepOutcome` and
`TransformException` sealed permitted sets are fixed per SPI major; the `api-compat` japicmp profile enforces the
gate in CI. `manipulation-records` is frozen alongside (this module's signatures reference its types, and
`manipulation-records` re-exposes the Kroxylicious record model). See
[docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc).

`kroxylicious-api` and `kroxylicious-identity-api` are `provided` — the proxy supplies them at run time. The
identity API is referenced by exactly one frozen type, `io.kroxylicious.identity.Subject`, on `StageInput` and
`PayloadContext`; nothing else from Kroxylicious crosses the seam. The payload-scope contract pins
`kroxylicious-identity-api` as a compile-visible `provided` dependency on purpose.

The `test-jar` ships `PayloadCodecConformanceTest` (included alone, via `maven-jar-plugin` test-jar goal) — the
kit third-party codec authors run to prove their codec.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SPI-01 | Record scope: `RecordTransformService` → `RecordTransform` returning `CompletionStage<StepOutcome>`, sealed over `StepEdit`/`StepFailure`. | `spi.record`; `StepOutcomeTest` |
| FR-SPI-02 | Payload scope: `PayloadTransformService` → `PayloadTransform` over a bytes- or tree-backed `Payload`, with `PayloadCodec` and `CodecTag`. | `spi.payload`; `PayloadTransformServiceTest` |
| FR-SPI-03 | `Payload` reuses a carried tree iff codec class `==`, `schemaKey` equal, tree type matches; else encode once and re-parse; writes encode lazily, at most once. | `Payload#as`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| FR-SPI-04 | `PayloadContext` exposes topic, partition (boxed), subject and folded headers in a managed pipeline; null/empty out-of-band (`PayloadContext.simple()`). | `PayloadContext`; `nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline` |
| FR-SPI-05 | `TransformException` sealed over `PermanentTransformException` / `TemporaryTransformException`. | `spi.error` |
| FR-SPI-06 | Initialization contexts offer `pluginInstance` and `serviceClient`. | `TransformInitializationContext`, `PayloadInitializationContext` |
| FR-SPI-07 | The test-jar ships `PayloadCodecConformanceTest`; `manipulation-sdk` ships the shared `RecordMemberTarget` grammar. | `pom.xml`; `RecordMemberTarget` |
| NFR-COMPAT-01 | Additive-only evolution within a major; japicmp gate breaks the build otherwise, 0.x included. | `pom.xml`; `docs/spi-compatibility.adoc#what-the-gate-checks` |
| NFR-COMPAT-02 | CI resolves the baseline via `etc/resolve-api-compat-reference-version.sh`; inert with no release, failing if a release exists but cannot be resolved. | `.github/workflows/ci.yml` |
| NFR-COMPAT-03 | Sealed `StepOutcome` and `TransformException` fixed per SPI major; `CodecTag` shape frozen; javadoc is the contract. | `docs/spi-compatibility.adoc#policy-at-a-glance` |
| NFR-DEP-02 | `kroxylicious-api` / `kroxylicious-identity-api` `provided`; `manipulation-records` keeps the internal-model coupling and re-exposes `kroxylicious-api` at normal scope. | `pom.xml`; `docs/upgrading-kroxylicious.adoc#where-the-binding-lives` |
| NFR-DEP-03 | Codec classes and SPI packages are never shaded/relocated (the `CodecTag` identifies a codec by `Class`; relocation silently deopts every tag check). | `spi.payload.package-info` ("Shading") |

*Corrected wordings:* FR-SPI-07 stays as written — the grammar lives in `manipulation-sdk`, not here, and this
module ships only the conformance kit. The record-scope contract's failure semantics were historically worded
"exception types and wrapping are unspecified"; as built, both scopes share the categorisation channel (error
package): throw `PermanentTransformException`/`TemporaryTransformException` to categorise; anything else is
permanent; attribution/wrapping detail remains unspecified.

Collaborates on: FR-PIPE-04…06 (the fold calls into these types), NFR-BUILD-01/02.

## Threat model

**Trusted:** the proxy runtime that loads and invokes plugins; the operator's plugin selection. **Semi-trusted:**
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
| Failure messages embed payload bytes, then land in logs | Not in scope here — plugins own their messages; see the plugin-author guide (failures may surface to clients via `recordErrors`) |

**Not a boundary:** plugins can do anything to the records they are handed (that is their purpose). The SPI's job
is to keep the *engine's* invariants (offsets, producer state) unrepresentable in a plugin's edit surface — and it
does: `RecordEdit` has no channel for them.

## Architecture and decisions

- **Two scopes, deliberately asymmetric.** Payload steps are reusable across key/value/headers; only `ApplyTo`
  crosses the seam, one level deep, keeping configuration flat.
- **Sealed outcomes.** `StepOutcome` and `TransformException` are `sealed`; the permitted sets are the frozen
  contract. Subclassing a case is additive; a third case is a major.
- **`Payload` tree ownership.** `read` may return the carried tree (ownership passes to the caller, the payload
  is spent on `write`); reference-identical return = "no change". This is the zero-marshalling rule's teeth.
- **Class-typed `CodecTag`.** `(Class<? extends PayloadCodec<?>>, @Nullable Object schemaKey)` — identity without
  a namespace convention; `schemaKey` is value-semantic and codec-chosen (registry id for framed codecs).
- **Identity crosses the seam once.** `Subject` (`io.kroxylicious.identity.Subject`) is the only non-project,
  non-kroxylicious-api type referenced; `kroxylicious-identity-api` is `provided` and used for exactly that type.
- **Error model in its own package** so neither scope imports the other to name a failure type; both and the
  machinery agree on the categorisation channel. `HeaderView` (records module) likewise keeps headers kroxylicious-free.
- **Named services separate from both scopes** (`ServiceFactory`): resources with filter lifetime, created on the
  startup thread before steps configure, closed after steps close, in reverse creation order.

## Using it

Read the package documentation (`spi.record`, `spi.payload`, `spi.error`, `spi.service`) — it is the contract.
Build lifecycle: `configure` once at startup (throw to fail startup), transform per invocation, `close` at shutdown.
Threading: assembly thread invokes, sequentially per record; different records may run concurrently — transforms
must be thread-safe and stateless per record. For codecs: implement `PayloadCodec`, run the conformance kit,
never shade the module. See the plugin-author guide.

## Testing

`StepOutcomeTest`, `TransformExceptionTest`, `PayloadTransformServiceTest`, `RecordTransformServiceTest`
(ServiceLoader wiring), `PayloadCodecConformanceTest` (ships in the test-jar), plus engine-level coverage in
`manipulation-filter` tests and `manipulation-it` end-to-end. Run `mvn verify -pl manipulation-spi`.

## See also

- [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) — the freeze policy and the japicmp gate
- [docs/plugin-author-guide.adoc](../docs/plugin-author-guide.adoc) — how to write a step
- [docs/upgrading-kroxylicious.adoc](../docs/upgrading-kroxylicious.adoc) — the `kroxylicious.version` pin
- `manipulation-sdk` — the member-target grammar plugins share
