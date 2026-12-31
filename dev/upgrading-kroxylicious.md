# Record Manipulation Filter — Upgrading Kroxylicious

*This page is for maintainers of this project: how to bump the Kroxylicious dependency this filter is built against. It is not a Proxy User guide and not a plugin-developer guide — see [proxy-user-reference.adoc](../manipulation-docs/proxy-user-reference.adoc) for deployment and [plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc) for writing plugins. It assumes you can build the project and read its build files.*

<a id="what-this-page-is"></a>
## What this page is, and is not

This page is the playbook for moving the `kroxylicious.version` property in the parent `pom.xml`. It covers what the project actually consumes from Kroxylicious, what breaks or drifts when the pin moves, how the testing artifacts are aligned, and what the build insists on before you merge the bump.

It is not a guide to deploying the filter (see the Proxy User reference) and not a policy for the project's own API (see the [SPI compatibility policy](../manipulation-docs/spi-compatibility.adoc)). The two interact in exactly one place, which this page calls out: this project's published API references types from the Kroxylicious jars, so an upstream change can in principle surface as a breakage of this project's published contract. When it does, treat it as a deliberate release decision, not as a build nuisance.

<a id="the-one-property"></a>
## The one property

Every Kroxylicious artifact this project consumes is pinned by a single property at the top of the parent `pom.xml`:

```xml
<kroxylicious.version>0.25.1</kroxylicious.version>
```

It feeds two things: the `kroxylicious-bom` import (which manages `kroxylicious-api`, `kroxylicious-runtime`, `kroxylicious-identity-api`, `kroxylicious-filter-test-support`, `kroxylicious-integration-test-support` and friends), and one explicit entry for `kroxylicious-integration-test-support`, which is declared with the same pin. Do not pin Kroxylicious versions anywhere else — no module declares its own, and no profile or workflow carries a second copy. If you find one during an upgrade, that itself is a bug.

One Kroxylicious artifact is **not** covered by that pin, by design (see [aligned-dependencies](#aligned-dependencies)): `io.kroxylicious.testing:testing-junit5-extension` is published by Kroxylicious's separate testing project on its own release train, and this project pins it with its own property, `kroxylicious.testing.version`.

A second, deliberate coupling lives in the same `<properties>` block: the third-party pins aligned with the Kroxylicious build (see [aligned-dependencies](#aligned-dependencies)). An upgrade is complete when both blocks have been considered, not when the one property has changed.

<a id="what-this-project-consumes"></a>
## What this project consumes from Kroxylicious

Compile (`main`) dependencies:

| Module | Artifact(s) | Used for |
|---|---|---|
| `manipulation-filter` | `kroxylicious-api` | The wire engine lives here (`manipulation.filter.engine`): it is built directly on Kroxylicious's vendored Kafka record model (`io.kroxylicious.kafka.common.record.internal.*`) and shared utilities (views, encoder, driver, decompression-limit decoder). This module is where the coupling concentrates — see [where-the-binding-lives](#where-the-binding-lives). |
| `manipulation-core` | `kroxylicious-api` (normal scope), `kroxylicious-identity-api` (provided) | `PluginConfigurationException`, thrown from the public `RecordTransformService.configure` signature, and `io.kroxylicious.identity.Subject`, exposed by `StepInput.subject()` / `PayloadContext.subject()`. Part of this project's published API (the `core` packages). `kroxylicious-api` is a normal (compile) dependency by design: the record-scope SPI signatures expose record types, so plugin developers resolve it transitively regardless, and `core.record` surfaces two vendored types in covered signatures (`BatchView.compression()` returns the internal `CompressionType`; `BatchView.timestampType()` the vendored `TimestampType`). The provided-scope identity API is supplied by the proxy at runtime. The SPI deliberately references the stable `Subject`, not the deprecated `Identity` bridge. |
| `manipulation-filter` | `kroxylicious-api`, `kroxylicious-identity-api` | The proxy filter interfaces (`ProduceRequestFilter`, `FetchResponseFilter`, `ShareFetchResponseFilter`, `FilterFactory`, …), the plugin/config annotations, the generated message classes (`ProduceRequestData`, `FetchResponseData`, `ShareFetchResponseData`, `ProduceResponseData`, and `Errors`), `TopicNameMapping` for topic-id resolution, and the `Identity`/`Principal` types matched by the `clientSubject` predicate. |
| `manipulation-core`, `manipulation-filter`, `manipulation-steps`, `manipulation-frame`, `manipulation-format-json-jackson2`, `manipulation-format-avro-generic`, `manipulation-registry-confluent`, `manipulation-test-plugins` | `kroxylicious-api` | The plugin annotations (`@Plugin`, `@PluginImpl`, `@PluginImplConfig`, `@PluginImplName`). |
| `manipulation-validation-check` | — | No direct Kroxylicious dependency. The neutral `CheckValue`/`Check` model and the CEL backend reference nothing from the proxy. |
| `manipulation-registry-confluent` | `kroxylicious-api` (provided) | The plugin annotations for the `SchemaRegistryClientFactory` named service and nothing else — it sees the SPI through its `manipulation-core` dependency and does not reference the proxy, the engine or the vendored record model. |
| `manipulation-core` (`core.schema` packages) | — | No direct Kroxylicious dependency either. It sees the SPI through its sibling `core` packages in `manipulation-core` (the failure cases its exceptions subclass); it does not reference the proxy, the engine or the vendored record model. |

Test dependencies (not part of the shipped jars):

| Module | Artifact(s) | Used for |
|---|---|---|
| `manipulation-filter`, the plugin modules, `manipulation-test-plugins` | `kroxylicious-filter-test-support` (BOM-managed) | `MockFilterContext` and record-building helpers for unit tests. |
| `manipulation-filter` | `kroxylicious-runtime` (BOM-managed, test scope) | The proxy's own configuration parser, used to assert binding behaviour end-to-end; never on the main classpath. |
| `manipulation-it` | `kroxylicious-integration-test-support` (BOM-managed) | `KroxyliciousTester` et al. — the in-process proxy harness. |
| `manipulation-it` | `testing-junit5-extension` (`kroxylicious.testing.version`) | Annotation-driven provisioning of the in-VM KRaft Kafka cluster. |
| `manipulation-it` | `kafka_2.13` (`kafka-broker.version`) | The in-VM broker. `provided` scope in the testing BOM, so declared explicitly, test scope. |
| `manipulation-it` | `awaitility`, `log4j-core`, `log4j-slf4j2-impl` (`awaitility.version`, `log4j.version`) | Test ergonomics and logging; aligned to the testing project's build. |

<a id="what-drifts"></a>
## What drifts on upgrade

In rough order of risk. "No stability promise" means what it says: Kroxylicious makes no compatibility commitment for these packages, across any kind of release, including patch releases.

### The vendored record model (internal, no stability promise)

`kroxylicious-api` carries, alongside the proxy's own API, a vendored fork of Apache Kafka's client record model: `io.kroxylicious.kafka.common.record.internal.*` (record and batch implementations — `MemoryRecords`, `DefaultRecordBatch`, `DefaultRecord`, `MutableRecordBatch`, `RecordBatch`, the legacy v0/v1 classes, …), plus the codec support in `io.kroxylicious.kafka.common.compress.*`, the header model in `io.kroxylicious.kafka.common.header(.internals).*`, shared utilities in `io.kroxylicious.kafka.common.utils.*` (`ByteBufferOutputStream`, `ByteUtils`, `Utils`, `BufferSupplier`) and `io.kroxylicious.kafka.common.record.TimestampType`.

Kroxylicious tracks Apache Kafka upstream through a vendoring toolchain rather than maintaining a stable facade of its own; the 0.25.1 artifact carries a record model built from the Apache Kafka 4.3.0 sources. A Kroxylicious release can therefore change these classes for reasons that have nothing to do with this filter — the vendored Kafka moved — and it can change them without notice.

`manipulation-filter` (`manipulation.filter.engine`) is built directly on these types (the view implementations, encoder, driver, decompression-limit decoder), and `manipulation-core`'s covered `core.record` views expose two of them in covered signatures (`CompressionType`, `TimestampType`). `manipulation-filter` also imports them directly (`BaseRecords`, `MemoryRecords`, `MutableRecordBatch`, `CompressionType`). A bump that renames, moves or changes the behaviour of any of these classes fails at compile time. Fix the code; do not paper over drift with casts, reflection or `@SuppressWarnings`.

One subtlety worth knowing before you start: two of these internal types surface in `manipulation-core`'s *covered* signatures — `BatchView.compression()` returns the internal `CompressionType`, `BatchView.timestampType()` the vendored `TimestampType` — and the record-scope SPI's `RecordTransformService.configure` throws `PluginConfigurationException`. (The engine itself — `RecordFrames`, `BatchTransform`, … — moved to `manipulation-filter` in the 2026-12 consolidation; it is not covered by the SPI policy, so `RecordFrames.of(BaseRecords)` is no longer a covered signature.) Records and views do **not** expose Kroxylicious's vendored `Header`: headers cross the engine and both contracts as `manipulation-core`'s own `HeaderView`, so the pinned `io.kroxylicious.kafka.common.header(.internals).*` classes stay an implementation detail of the encoder, decoder and views.
That coupling is deliberate (an adapter layer over the record model would re-implement Kafka's formats) and is discussed under [japicmp](#japicmp).

### The generated message classes (internal, no stability promise)

`io.kroxylicious.kafka.common.message.*` and `io.kroxylicious.kafka.common.protocol.Errors` are generated from Apache Kafka's JSON message specifications, and they change when the specifications change. `manipulation-filter` uses them to short-circuit produce requests (KIP-467), to rewrite failed fetch/share-fetch partitions in place, and to tag response error codes.

Drift here takes two forms: a class or accessor that moved (compile failure — easy to find and fix), or a *semantic* change in the response shape — e.g. in how produce v8+ carries `recordErrors` — which no compiler will catch. The semantic changes are pinned by unit tests (the KIP-467 wire surface is asserted record-by-record) and by the integration tests; they are the reason the full gate under [the-gate](#the-gate) is not optional for an upgrade.

### The proxy filter surface (stable in practice, but Kroxylicious's to change)

`io.kroxylicious.proxy.filter.*` (the filter interfaces and their supporting types), `io.kroxylicious.proxy.filter.metadata.TopicNameMapping` and `io.kroxylicious.proxy.plugin.*` are Kroxylicious's own plugin API. They do change occasionally — new request/response versions, new filters, deprecations — but far more rarely than the record model, and they are designed to evolve. This project does not get to assume stability, only observe it: when something there moves, the fix is mechanical and localized.

### The identity bridge (deprecated for removal)

`io.kroxylicious.identity.Identity` and friends are the 0.25.x bridge types for the `clientSubject` predicate, and they are deprecated for removal in 0.25.x; this project compiles against them with `@SuppressWarnings("removal")`. **Check this on every upgrade**: when the bridge is removed, the predicate needs to move to whatever replaces it, and that is a real change to `CompiledManipulation`/`RecordManipulation`, not a version bump. The plugin SPIs are insulated from this: they expose `io.kroxylicious.identity.Subject`, the stable identity model (`kroxylicious-identity-api`, `provided` scope), and the filter converts at the seam (`new Subject(identity.principals())`), so bridge removal moves only the predicate and the conversion, never the frozen SPI.

<a id="where-the-binding-lives"></a>
## Where the binding lives, and why `manipulation-filter` is the blast radius

`manipulation-filter` (`manipulation.filter.engine`) is the blast radius not because it is fragile but because of how it is built: the engine was ported from Kroxylicious's own record-processing code and operates directly on the vendored model — there is deliberately no adapter layer between the engine and the record model. `manipulation-core` is the seam: its covered `core.record` views expose two vendored types (`CompressionType`, `TimestampType`), so a drift there is a covered-signature issue, not just a compile error. Consequences:

- a drift in the internal packages is, in the vast majority of cases, a compile error in `manipulation-filter` (plus the corresponding test expectations) and in `manipulation-core`'s `core.record` package;
- the blast radius is auditable in two steps: `grep -r 'io.kroxylicious' manipulation-filter/src/main/java/io/github/tombentley/kroxylicious/manipulation/filter/engine` and `grep -r 'io.kroxylicious' manipulation-core/src/main/java/io/github/tombentley/kroxylicious/manipulation/core/record`;
- no other module carries this degree of coupling. The plugin modules under `manipulation-plugins/` touch only the plugin surface; `manipulation-registry-confluent` uses Kroxylicious solely for the plugin annotations; `manipulation-core`'s `core.schema` packages reference nothing from Kroxylicious at all.

`manipulation-filter` is also the concentration point for the generated message classes and the filter interfaces. The rest of the project follows from there.

<a id="aligned-dependencies"></a>
## Dependencies that are not managed by the Kroxylicious BOM

These live in the same `<properties>` block as the pin and must be considered with it.

### The testing extension (separate release train)

`io.kroxylicious.testing:testing-junit5-extension` is published by Kroxylicious's testing project, not by Kroxylicious itself, and it is not in the Kroxylicious BOM. It provisions the in-VM Kafka cluster the integration tests run against. Bump it deliberately: check what Kafka version that release builds against, and align [kafka-broker-version](#kafka-broker-version) with it. The 0.16.0 extension builds against Kafka 4.3.1, which is why the project pins `kafka-broker.version` to 4.3.1.

### The `kroxylicious-integration-test-support` harness

In the Kroxylicious BOM, so it follows the pin automatically — but it is the other half of the integration-test rail (`KroxyliciousTester`, `KroxyliciousConfigUtils`, `NamedFilterDefinitionBuilder`) and it is the piece that loads this project's plugins into an in-process proxy. Breakage in it after an upgrade shows up only in the ITs, which is one more reason the ITs are part of the gate.

<a id="kafka-broker-version"></a>
### `kafka-broker.version`

The version of `org.apache.kafka:kafka_2.13` used as the in-VM broker in `manipulation-it`. It must match the `kafka.version` the testing project builds against — currently 4.3.1. `kafka_2.13` is `provided` scope in the testing BOM, so `manipulation-it` declares it explicitly. Misalignment does not fail at compile time; it fails every IT at startup with a parameter-resolution error for `kafka/server/KafkaConfig`. If you bump one and forget the other, this is how you find out.

`kafka-clients` needs no pin here at all: nothing in this project compiles against it — the vendored model in `kroxylicious-api` is self-contained (its codec dependencies arrive with the artifact). The only Apache Kafka artifact this project pins is the broker jar for the ITs, aligned to the testing project as above.

### `awaitility` and `log4j`

Test-only; aligned with what the testing project builds against (currently 4.3.0 and 2.26.1). Bump alongside `kroxylicious.testing.version`, not independently.

### `micrometer`, `jackson`, `slf4j`

Aligned with the Kroxylicious 0.25.x build (1.17.1, 2.22.3, 2.0.20 respectively) and in the `dependencyManagement` as BOM imports. The proxy supplies micrometer at runtime (this project's `manipulation-filter` builds meters against the global registry, `provided` scope), the proxy's configuration parser supplies Jackson databind at runtime (this project depends on `jackson-annotations` only), and the proxy provides SLF4J. Running a second, different version of any of these inside our jars — or testing without matching them — would be testing a configuration we never ship. Move them when Kroxylicious moves them, and cite the Kroxylicious release's own property values.

<a id="the-upgrade-procedure"></a>
## The upgrade procedure

1. **Pick the target deliberately.** The pin must match the Kroxylicious deployment you run (or will run) — see [deployment-reality](#deployment-reality). Do not take "latest" as the selection criterion. Patch releases are not automatically safe: the internal model arrives through the vendoring toolchain in every kind of release.
2. **Read upstream's release notes** for the range you are crossing, in particular for the record model, the message specifications and the identity bridge. Kroxylicious's notes will not call out everything that matters to this project (it cannot see our usage), so treat them as a starting point, not a guarantee.
3. **Change the property** in the parent `pom.xml`. If the new Kroxylicious release also moved micrometer/jackson/slf4j, move those in the same edit.
4. **Check the testing rail.** If a newer `testing-junit5-extension` exists for the Kroxylicious line you are moving to — or if the one you have builds against a different Kafka — align `kroxylicious.testing.version`, `kafka-broker.version` (and `awaitility.version` / `log4j.version` if they moved).
5. **Build.** Expect compile failures localized in `manipulation-filter` (the `manipulation.filter.engine` package and its message-class usage), in `manipulation-core`'s `core.record` package, or in the identity-predicate code. Fix them properly. If a fix appears to require changing the *meaning* of the engine (not merely its source), stop: that is an engineering task with its own review, not an upgrade commit.
6. **Run the gate.** [the-gate](#the-gate) is not optional for this change.
7. **Update the docs that quote the pin** — the README's "currently **0.25.1**" line and the installing section of the Proxy User reference. They quote the version by hand.
8. **Land it as one commit** — `build: bump kroxylicious.version 0.25.1 → <target>` — with the testing-rail alignments in the same commit if they moved. Splitting the pin from its testing-rail consequences strands the ITs on a mismatched broker.

<a id="the-gate"></a>
## The gate: `mvn verify`, including the integration tests

```shell
mvn -B -ntp verify
```

This is the same command CI runs (once the API-compatibility gate is enabled at the freezing release, CI additionally resolves its baseline first — see [japicmp](#japicmp)). It compiles, enforces the build checks (enforcer, formatter, impsort, checkstyle, spotbugs, license), runs the unit tests, and runs the integration tests in `manipulation-it`: a real in-VM KRaft Kafka cluster behind a real in-process Kroxylicious proxy, provisioned by the testing extension. No docker is involved. The ITs are what makes the gate meaningful for an upgrade — unit tests cannot see a wrong wire shape coming out of the proxy — and they add only on the order of a minute.

For inner-loop iteration `mvn verify -DskipITs` is fine, but a bump is never *merged* on that evidence; CI fails instead.

Two practical notes:

- When iterating on `manipulation-it` itself, resolve sibling modules from the reactor (`mvn -pl manipulation-it -am verify`), never from stale artifacts in your local repository — a stale jar produces an "unknown plugin instance for name" failure at startup, not a hint that your jar is out of date.
- `manipulation-filter` (the `manipulation.filter.budget` meters) builds meters against micrometer's global registry exactly as the proxy wires it; the pin alignment rules in [aligned-dependencies](#aligned-dependencies) are what keep that faithful.

<a id="japicmp"></a>
## How the japicmp gate relates

The API-compatibility gate described in the [SPI compatibility policy](../manipulation-docs/spi-compatibility.adoc) compares this project's artifacts against this project's *last release*. It does not watch Kroxylicious; the kroxylicious pin does not move its baseline, and running an upgrade does not change what the gate does. What the upgrade can do is change this project's artifacts.

Note that this project's published API already exposes Kroxylicious types in public signatures (see [what-drifts](#what-drifts)). The consequences, in the order they will actually happen:

1. an upstream change to one of those types — say, a removal or a package move — fails compilation of `manipulation-filter` (the engine) or `manipulation-core` (`core.record`) first. That is the signal, and it arrives whether or not any release has ever been cut;
2. if the repair changes a public signature of a covered module, this project's artifacts now differ from its last release, and the japicmp gate fails the build — by design. That outcome is a release decision with the options spelled out in the [SPI compatibility policy](../manipulation-docs/spi-compatibility.adoc#breaking-the-policy-on-purpose), not something to silence with `-Djapicmp.skip`;
3. if the repair does not change any public signature, the gate is silent and correct: nothing downstream of this project can tell the bump happened.

The gate is disabled in CI until the freezing release is tagged and published (see [ADR 0008](adrs/0008-spi-compatibility-gate-and-freezing-release.md)), so none of this is enforced yet — but the compile-failure signal always works, and the discipline of not changing published signatures in an upgrade commit should hold regardless.

<a id="deployment-reality"></a>
## The pin is the deployment contract

Everything on this page rests on one fact: this filter is compiled against the pin and loaded into a proxy running a specific Kroxylicious. The vendored record model makes no promise across releases, so "built against 0.25.1, run against whatever the Proxy User deployed" can fail at link time — a class that moved is a `NoClassDefFoundError` / `NoSuchMethodError`, not a graceful degradation.

Proxy Users are told this in the Proxy User reference: the pinned version must match the deployment. The matching discipline runs both ways:

- releases of this project document the Kroxylicious version they were built and verified against; the Proxy User installs the filter jars to match their proxy, or upgrades the proxy to match the filter;
- an upgrade commit here should be made when (or in anticipation of) the deployment moving, verified against that line — not "sometime, to stay current".

<a id="deferred"></a>
## Recorded as deferred

The Kafka *client* version matrix for the integration tests — for example, verifying the ITs against the last two supported Kafka client lines in CI — is a release-time decision and is deliberately not taken here. It goes with the first release, not with this page or with any single upgrade. If you are cutting that release, decide the matrix then and record it here and in the workflow.

<a id="checklist"></a>
## The upgrade checklist

- [ ] Target version chosen because the deployment runs it — not because it is newest
- [ ] Upstream release notes for the crossed range read, record model and message classes specifically
- [ ] `kroxylicious.version` changed in the parent `pom.xml`; no second pin lurking anywhere
- [ ] micrometer / jackson / slf4j moved if Kroxylicious moved them
- [ ] `kroxylicious.testing.version` / `kafka-broker.version` / `awaitility` / `log4j` aligned with the testing project
- [ ] Identity bridge usage re-checked (`@SuppressWarnings("removal")` still warranted, or predicate ported)
- [ ] `mvn -B -ntp verify` green, ITs included (not `-DskipITs`)
- [ ] README and proxy-user-reference pin quotations updated
- [ ] Single commit, message naming both versions
