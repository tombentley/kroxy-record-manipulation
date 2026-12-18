# manipulation-format-avro-generic

The Avro (generic datum tree) format module for the schema registry: the built-in compiler for `AVRO` documents,
and the shared Avro decode-validation helpers. A library — the compiler is a plugin discovered by the proxy
runtime; the helpers are plain functions.

## What this module does

`AvroSchemaCompiler` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler`)
compiles a registry-served `AVRO` schema document into a compiled artifact at fetch time. `AvroValidation` is the
allocation-free decode-walk used to check that a payload conforms to a compiled schema, bounded by a
declared-items budget — used today by the record-scope enforcer. Both are **transitional**: the AVRO flavour's
artifact recasts as a `PayloadParser<Object>` with a strict pre-flight walk (bounded item budget, bounded
nesting depth), at which point this module sheds the raw-`Schema` artifact and the standalone helpers. The raw
type (`AVRO`) and the tree token (`avro-generic`) are stable across that recast.

Deliberately **not** in it: codecs (they belong to their own modules), framing (see
`manipulation-framing-confluent`), registry access (the compiler is a fetch-time party; it never fetches
anything), and validation for other formats.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
do not configure anything here directly: the compiler is an enumerated plugin (`SchemaCompiler` plugin type) that
the proxy's registry discovers at startup; being unconfigured, it runs as-is on its built-in defaults. Javadoc is
the contract — read the package documentation.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-07 (collaborates) | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; the loaded set fails configuration naming both classes and code sources on a duplicate (raw type, tree type) capability, and on a shared tree-type token from different classes. | `AvroSchemaCompiler`; `manipulation-schema-model`'s `SchemaCompilers`; `ServiceRegistrationTest` |
| FR-SR-06-adjacent | An `AVRO` payload is decode-walked with an allocation-free decoder: it must decode to exhaustion (trailing garbage is a conformance failure) and may not declare more array/map elements than the bound (default 1 000 000; `0` disables) — so a tiny payload declaring unbounded repetitions is rejected before any allocation exists. | `AvroValidation`; `avroNullItemBombFailsFastWithoutAllocation` |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — Avro's `Schema.Parser` makes no network or filesystem access; remote schema references (Confluent's `references` feature) fail compilation as content failures. | `AvroSchemaCompiler` javadoc |

Collaborates on: FR-SR-05/06 (the enforcer consumes the helpers), NFR-DEP-01.

## Threat model

**Trusted:** the Proxy User (classpath ownership) and the proxy runtime. **Untrusted:** the schema registry —
every schema document and response byte is hostile until parsed — and the records flowing through.

| Threat | Mitigation |
|---|---|
| Hostile schema document at compile time (pathological recursion, giant documents) | Compilation happens at fetch time only, once per (id, flavor), on the client's daemon executor; a failing compiler is recorded as a per-flavor failure on the entry (fail closed, other flavors unaffected); JDK stack depth bounds recursion. Bounding compile-time *CPU/memory* beyond that has **no mitigation** — accepted (compile is at most once per id+flavor per cache lifetime; classpath ownership is the Proxy User's) |
| Attacker-declared array/map repetition ("items": null bombs) driving heap allocation | `AvroValidation` walks with an allocation-free decoder and an `ItemBudget` — nothing is materialised proportional to declared counts; the bound rejects before allocation; nesting depth capped at 1024 |
| Unbounded nesting driving stack exhaustion | `MAX_AVRO_DEPTH` (1024) in the walk; `StackOverflowError` from any compiler/plugin maps to a permanent, recorded failure at fetch time |
| Trailing garbage smuggled past a partial decoder | The walk must decode to exhaustion; leftover bytes are a conformance failure |
| Compile failure text embedding payload/schema bytes | Artifact (and helper) messages are static descriptions plus the typed id — never payload bytes; the schema document is registry *metadata* (see the residual in the format-extraction plan, §4.9) |
| Credentials | HTTP Basic to the configured registry host only, plaintext in config — *no mitigation beyond file permissions*; TLS via JVM `javax.net.ssl.*` properties |

**Not a boundary:** a *valid* attacker-chosen schema is a valid schema. Classpath ownership is the project's
top-level accepted risk (a lone third-party compiler replaces the shipped one for its flavor — logged at startup,
duplicate capabilities fail configuration).

## Architecture and decisions

- **Transitional module, born for step extraction.** This module exists because the framing module dropped
  `org.apache.avro`: the compiler and the Avro helpers are format-specific and belong with the format. The raw
  `Schema` artifact and the standalone `AvroValidation` are the legacy shapes — the AVRO flavour plan recasts the
  artifact as a `PayloadParser<Object>` (strict pre-flight walk, item budget, nesting depth, trailing-garbage
  rule) and deletes the helpers in favor of the artifact's `parse`. The tree token `avro-generic` and the raw
  type `AVRO` are stable across the recast.
- **Dependency direction:** format → schema-model; never format → framing; framing never depends on format.
- **Format code owns the format's rules.** One implementation of the Avro budget/walk rule, shared by every
  consumer — no per-module copies.
- **Two-phase wiring, unconfigured today.** The compiler carries the empty `AvroSchemaCompilerConfig` (the
  annotation's `configType` is mandatory); enumerated without a bound entry, it runs as-is and is never
  initialized. The config record is the placeholder for the pre-flight-walk OOM opt-out
  (`avro.preFlightWalk`, default on) when the artifact lands.
- **Compiled-schema identity is the tree token.** `TreeType.AvroGeneric` (`avro-generic`); the parametric
  `AvroSpecific` token exists for wired deployments and is not config-selectable.

## Using it

Declare a normal-scope dependency on this module (it is co-installed with `manipulation-schema-registry`
deployments that validate Avro). Deployments validate `AVRO` payloads through the record-scope enforcer today;
the payload-scope path (and the codec) lands with the AVRO flavour plan. The javadoc —
`AvroSchemaCompiler`, `AvroValidation`, and the package documentation — is the contract.

## See also

- `manipulation-schema-model` — `SchemaCompiler`, `SchemaEntry`, `SchemaCompilers`, the failure types
- `manipulation-framing-confluent` — the wire framing and the registry client
- `manipulation-format-json-jackson2` — the sibling transitional format module (JSON)
- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — the enforcer section
