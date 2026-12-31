# Record Manipulation filter for Kroxylicious

[![CI](https://github.com/tombentley/kroxy-record-manipulation/actions/workflows/ci.yml/badge.svg)](https://github.com/tombentley/kroxy-record-manipulation/actions/workflows/ci.yml)

A [Kroxylicious](https://kroxylicious.io/) filter plugin that rewrites Kafka records in
flight — masking, header injection, recompression, and groundwork for record encryption
and signing — as an ordered pipeline of single-purpose plugins.

> **Status: early development.** This project is being built in phases; it is not ready
> for production use yet. Architecture decisions are recorded in `dev/adrs/`, and active
> work is planned in `dev/plans/` (see `dev/README.md`). Nothing here is stable; APIs will
> change.

## Modules

| Module | Description |
|---|---|
| `manipulation-spi` | The covered contract surface: the plugin SPIs (record scope and payload scope; the failure model; the named-service contract `ServiceFactory`), the views/edit model they are written over, the schema model a registry serves and the format-agnostic path-selection library (`manipulation.spi.path`) — depends on nothing in-repo |
| `manipulation-filter` | The Kroxylicious filter plugin and host: pipeline, YAML configuration, inflight byte-permit budget, and the wire engine (`manipulation.filter.engine`) |
| `manipulation-plugins` | Aggregator (packaging `pom`) for the plugin modules; plugins may not depend on `manipulation-filter` or on `manipulation.spi.internal.**` (enforced) |
| `manipulation-steps` | The general-purpose plugins: composition and flow (`Chain`, `ApplyTo`, `OnError`, the presence gates `FailOnNull`/`RemoveMemberOnNull`/`SynthesizeIfNull`) and utilitarian (`InjectHeader`, `SchemaValidation`) |
| `manipulation-frame` | `SchemaResolution` and `Reframe` — the payload-scope framing pipeline: resolves the schema identity at the head, strips framing once, re-frames at the boundary |
| `manipulation-format-json-jackson2` | JSON (Jackson 2) payload codec and property operations; the built-in `JSON` schema compiler and its parser artifact; the JsonNode path binding; `JsonDomainValidation` and `JsonRedaction` |
| `manipulation-format-avro-generic` | The built-in `AVRO` schema compiler and its parser artifact; the Avro path binding, `AvroRedaction` and `AvroDomainValidation` |
| `manipulation-validation-check` | The check engine for business-domain validation: the neutral `CheckValue` model, the `Check` SPI and the CEL backend that evaluates configured checks (internal library) |
| `manipulation-registry-confluent` | Confluent framing-family library: wire framing, the registry client/cache and the named-service factory that creates it (not a plugin) |
| `manipulation-test-plugins` | Scripted/recording plugins for unit and integration tests |
| `manipulation-it` | Integration tests against a real proxy and Kafka cluster |

Each module — and the `manipulation-docs/` directory and the demos under `demo/` (see `demo/README.md`) — carries its own `README.md` covering
its public API surface, the requirements it owns, and its threat model. Read the module's
README first.

## Requirements

- JDK 21+
- Maven 3.8.8+

The project pins a single `kroxylicious.version` property (currently **0.25.1**) for all
Kroxylicious artifacts it consumes. The filter is a normal Kroxylicious plugin loaded from
an external jar on the proxy's classpath — no changes to `kroxylicious-runtime` or
`kroxylicious-api` are required. Because it consumes Kroxylicious's internal record model
(`io.kroxylicious.kafka.common.record.internal.*` and generated message classes), the pinned
version must match (or be compatible with) the Kroxylicious deployment you run.

## SPI stability

A future release will freeze the SPIs — the public API of `manipulation-spi`, covered by
the SPI-compatibility policy. They are currently in flux;
nothing is frozen and APIs will change. The release that freezes them will be designated
by the project owner when it is ready — it is not tied to any version number in this
repository. The policy that applies from then on is in
[SPI compatibility policy](manipulation-docs/spi-compatibility.adoc).

## Documentation

- [Proxy User reference](manipulation-docs/proxy-user-reference.adoc) — configuration schema, error-handling
  semantics, the memory budget and decode-time caps, metrics, and sizing guidance.
- [Plugin developer guide](manipulation-docs/plugin-developer-guide.adoc) — how to build record-scope and
  payload-scope plugins: lifecycle, threading, error semantics, the zero-marshalling
  rule, packaging and testing.
- [SPI compatibility policy](manipulation-docs/spi-compatibility.adoc) — the semver policy for the
  published API modules, what counts as additive, and how the japicmp gate in CI
  enforces it.
- [Upgrading Kroxylicious](dev/upgrading-kroxylicious.md) — how to bump the
  `kroxylicious.version` pin: what drifts, how the testing artifacts are aligned, and
  what the build insists on.

## Build

```shell
mvn verify
```

This runs the build, checkstyle, SpotBugs, license-header and formatter checks — and the
integration tests in `manipulation-it` (a real in-VM Kafka cluster behind a real in-process
Kroxylicious proxy; no docker needed). To skip them during inner-loop builds:

```shell
mvn verify -DskipITs
```

Test selection uses JUnit 5 tags, via the `test.groups` / `test.excludedGroups` properties
in the parent pom — see [CONTRIBUTING.md](CONTRIBUTING.md#testing).

## License

Apache-2.0. See [LICENSE](LICENSE). This project is derived from the
[Kroxylicious](https://github.com/kroxylicious/kroxylicious) project; portions are
ported from it and retain the original Kroxylicious Authors copyright headers.
See [CONTRIBUTING.md](CONTRIBUTING.md).
