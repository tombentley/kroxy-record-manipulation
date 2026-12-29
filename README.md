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
| `manipulation-records` | Core engine: batch/record views, edit model, byte-splicing encoder, async bounded-window driver (ported from Kroxylicious) |
| `manipulation-spi` | Plugin SPIs: record scope (a plugin transforms whole records), payload scope (one record member's bytes; self-contained payload package) and the named-service contract (`ServiceFactory`) |
| `manipulation-sdk` | SDK helpers for plugin developers |
| `manipulation-budget` | Inflight byte-permit budget bounding record-processing memory |
| `manipulation-filter` | The Kroxylicious filter plugin itself |
| `manipulation-plugins` | Built-in plugins (e.g. `InjectHeader`, `OnError`, the presence gates `FailOnNull`/`RemoveMemberOnNull`/`SynthesizeIfNull`) |
| `manipulation-path-core` | Format-agnostic path selection: the compiled selector grammar, RFC 6901 locators and the `Match` API consumed by every path-based feature (internal library) |
| `manipulation-json-path` | The path-core binding over Jackson `JsonNode`: the tree walk, the RFC 6901 locator and `Match` delivery for JSON trees (internal library) |
| `manipulation-avro-path` | The path-core binding over Avro generic data: the schema-context tree walk, RFC 6901 locators from field names, map keys and array indices, and the schema-enumeration mode for zero-candidate gating (internal library) |
| `manipulation-validation-check` | The check engine for business-domain validation: the neutral `CheckValue` model, the `Check` SPI and the CEL backend that evaluates configured checks (internal library) |
| `manipulation-json-validate` | `JsonDomainValidate`, the payload-scope JSON domain-validation step (CEL predicates over configured paths; unframed or Confluent-framed JSON) |
| `manipulation-avro-validate` | `AvroDomainValidate`, the payload-scope Avro domain-validation step (CEL predicates over configured paths; Confluent-framed Avro, exhaustiveness-gated) |
| `manipulation-avro-mask` | `AvroMask`, the payload-scope Avro masking step (YAML literals coerced to the position's schema; Confluent-framed Avro) |
| `manipulation-format-json-jackson2` | JSON (Jackson 2) payload codec and property operations; the built-in `JSON` schema compiler and its parser artifact |
| `manipulation-format-avro-generic` | The built-in `AVRO` schema compiler and its parser artifact (payload validation against a registry schema) |
| `manipulation-schema-model` | The schema model a registry serves: typed schema ids, tree types, the compiler SPI and the compiled-schema container (library, not a plugin) |
| `manipulation-framing-confluent` | Confluent framing-family library: wire framing and the registry client/cache (not a plugin) |
| `manipulation-frame` | `Deframe` and `Reframe` — the payload-scope framing pipeline: strips framing once at the head, re-frames at the boundary (not a library) |
| `manipulation-schema-registry` | `SchemaRegistryValidate`, the payload-scope validation step (Avro and JSON Schema) |
| `manipulation-test-plugins` | Scripted/recording plugins for unit and integration tests |
| `manipulation-it` | Integration tests against a real proxy and Kafka cluster |

Each module — and the `docs/` directory and the demos under `demo/` (see `demo/README.md`) — carries its own `README.md` covering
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

A future release will freeze the SPIs — the public API of `manipulation-records` and
`manipulation-spi`, covered by the SPI-compatibility policy. They are currently in flux;
nothing is frozen and APIs will change. The release that freezes them will be designated
by the project owner when it is ready — it is not tied to any version number in this
repository. The policy that applies from then on is in
[SPI compatibility policy](docs/spi-compatibility.adoc).

## Documentation

- [Proxy User reference](docs/proxy-user-reference.adoc) — configuration schema, error-handling
  semantics, the memory budget and decode-time caps, metrics, and sizing guidance.
- [Plugin developer guide](docs/plugin-developer-guide.adoc) — how to build record-scope and
  payload-scope plugins: lifecycle, threading, error semantics, the zero-marshalling
  rule, packaging and testing.
- [SPI compatibility policy](docs/spi-compatibility.adoc) — the semver policy for the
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
