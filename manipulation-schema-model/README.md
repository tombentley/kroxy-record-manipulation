# manipulation-schema-model

The schema model a registry serves: typed schema ids, tree types, the compiler SPI and the compiled-schema
container. A library, not a plugin — no user configures anything here.

## What this module does

`manipulation-schema-model` defines the vocabulary shared by the schema-registry client, the framing
families and the format modules, *below* any framing family and *above* any format: `TreeType` (the tree
ecosystem an artifact speaks), `SchemaCompiler` (the open extension point that compiles a registry-served
schema document into an artifact), `SchemaEntry` (the immutable, per-flavor container the result travels in)
and `SchemaCompilers` (the pure resolver that validates a loaded set of compilers as a configuration). It is
the one place the failure types for the whole registry family live (`schema.model.exception`), layered on the
SPI's permanent/temporary model. The typed schema ids (`SchemaId`, `ContentId`, `GlobalId32`,
`FileSchemaId`) live in the SPI payload package (`spi.payload`): the payload's
`schemaId()` is part of the covered API, and a signature that returns an id is meaningless without the id
being reachable there.

Deliberately **not** in it: framing, HTTP, caching and coalescing (the framing modules and the registry
client), codecs, rule bodies, and any I/O at all — the only inputs are what the caller hands in. The
artifact is the `PayloadParser`; validation is parsing.

## Public API

**Internal to this project; deliberately unfrozen.** The schema model is young and tracks the format
extraction — do not link against it from outside this repository expecting stability. It carries no
Kroxylicious dependency, so the proxy is not required to run it.

Javadoc is the contract — the two packages document it: `schema.model` (ids, tree types, the compiler
SPI, the container, the resolver) and `schema.model.exception` (the shared failure types).

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-07 | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; duplicate (raw type, tree type) capability fails configuration naming both classes and code sources; token names unique across loaded compilers (enforced separately). | `SchemaCompiler`, `SchemaCompilers`; `SchemaCompilersTest` |
| FR-SR-03 | Content failures are permanent (`RegistryContentException`), transport failures temporary (`RegistryUnavailableException`), 404 permanent-but-own-type (`SchemaNotFoundException`); categorisation never diverges between client, plugin and consumers. | `schema.model.exception` package; `SchemaExceptionsTest` |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — a compiler that fetches a remote `$ref` is broken, not helpful. Contract obligation; enforcement lives in the format modules. | `SchemaCompiler` javadoc |
| UC-3 (collaborates) | Registry-framed, schema-conformant validation; end-to-end evidence lives in `manipulation-it`. | `SchemaRegistryValidateIT` |

Collaborates on: FR-SR-01/02, FR-SR-06, FR-SR-04/05 (implemented in `manipulation-framing-confluent`), NFR-DEP-01.

No new requirement IDs here; the FR-SR-07 reword to the compiler-plugin model lands with the later steps of
the format-extraction plan (payload-scope validation) in the consuming modules' READMEs and docs.

## Threat model

**Trusted:** the Proxy User (classpath ownership) — plugins, first- and third-party, anywhere on the
classpath, are classed trusted; that ownership is the project's accepted top-level risk (see Architecture
and decisions). **Untrusted:** the schema registry — every response it produces, including the schema
documents, is hostile until parsed and bounded — and the payload bytes downstream.

| Threat | Mitigation |
|---|---|
| Hostile registry content exhausts compile-time resources (huge or deep-nesting documents) | **No mitigation** in this module — bounded compilation is the compiler's obligation (see the format modules' bounds). The mitigating properties belong to the registry client (fetch-time executor isolation; per-(id, flavor) failure isolation and poison caching); startup log records what was loaded |
| Pre-truncation validator peak (validator allocates more than `maxProblems` before the list is capped) | **No mitigation** — `maxProblems` bounds retention, not peak allocation; `maxProblems == 1` (the default) fail-fast bounds it |
| Cross-registry `ContentId` confusion (two Confluent-family registries mint the same id values; the frame cannot tell them apart) | **No mitigation** here — typed ids namespace the id *kind*, not the registry instance; cross-registry keying is the framing/codec plan's problem |
| Two loaded compilers claim the same (raw type, tree type), or share a token name | Fail closed at configuration: startup fails naming both classes and code sources; duplicate capability and token uniqueness enforced separately |
| A consumer reads the wrong artifact from an entry (wrong type, or a flavor recorded as failed) | Fail closed: permanent `RegistryContentException` naming the raw type and flavor — never a `ClassCastException`, never a silent pass |
| A lone third-party compiler replaces the shipped behaviour for its flavor | By design — classpath ownership is the accepted top-level risk; the startup log and the two duplicate failures are loud configuration-time checks, not a gate |

**Not a boundary:** a registry-served schema that *compiles* is trusted to mean what it says — a valid but
attacker-chosen schema is still a valid schema. Nothing between "it parsed" and "it does what the schema
says" is claimed.

## Architecture and decisions

- **One model, below any framing family, above any format.** Confluent magic-byte ids and Apicurio
  ccompat/global-id ids are `SchemaId`s; Jackson 2, Jackson 3, Avro generic, Avro specific and Protobuf
  dynamic/compiled are `TreeType`s. Framing modules and format modules depend on this one; this module
  depends on `manipulation-spi` only.
- **Fetch-time compilation, never record time.** Entries are immutable; compilation happens once per
  loaded compiler for the raw type; the per-flavor outcomes ride inside the entry, so a flavor that fails
  to compile is recorded as failed — its consumers get a permanent content failure naming the raw type and
  flavor, while other flavors of the same id are served normally. Poison caching per (id, flavor) is the
  registry client's business, not this module's.
- **The artifact is the parser.** Artifacts built for this model are `spi.payload.PayloadParser`s —
  validation *is* parsing; there is no separate conformance class anywhere up the stack.
- **Typed ids namespace the kind, not the instance.** `ContentId` (Confluent, Apicurio ccompat default) and
  `GlobalId32` (Apicurio ccompat `globalId` mode) ship; both are 4-byte wire values. `GlobalId64` (only if
  Apicurio's legacy envelope is ever committed) and a Glue id (a separate framing module) are deliberately
  absent. Typed ids never travel per record — frames and headers carry the wire primitive; ids are minted at the
  resolution seam. The id types live in `spi.payload` — covered by the SPI-compatibility policy; this module
  consumes them.
- **Exceptions carry typed ids.** `SchemaNotFoundException` and `SchemaResolvingException` carry `SchemaId`
  (not `int`). `manipulation-framing-confluent`'s legacy copies were retired when the framing family was
  re-pointed at this module (step 3 of the format-extraction plan).
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted;
  vetting, signing and distribution are deployment concerns and this module has no opinion. Untrusted
  inputs (registry-served documents) carry their existing bounds in the compilers.
- **Bugs are not adversaries.** A throwing compile is wrapped by the caller into a permanent content
  failure and negatively cached per (id, flavor) — engineering behaviour with tests, not a threat
  mitigation.
- **Wiring is a value, not a mutated singleton** (ADR 0021): `initialize(Object)` produces an opaque,
  value-equal `CompilerInitialization` token; `create(token)` returns the compiling instance; the
  enumerated instance is never used for work once wired, and a compiler with no bound configuration is
  never initialized at all.

## Using it

Declare a normal-scope dependency on `manipulation-schema-model`. Obtain compilers from the proxy
runtime's plugin registry through an enumerating service (see `manipulation-schema-registry`) — never run
your own `ServiceLoader`. To add a schema type: implement `SchemaCompiler` (two-phase wiring per
`CompilerInitialization`), publish it as a `@Plugin` with its configuration type, list it in
`META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler`. The javadoc
is the contract — read `schema.model.package-info` and `SchemaCompiler`'s obligations before writing one.

## See also

- `manipulation-framing-confluent` — the Confluent framing family: wire envelope, registry client and cache
- `manipulation-schema-registry` — the named-service factory that enumerates compilers through the proxy's plugin registry
- `manipulation-spi` — the failure model these exceptions subclass (`PermanentTransformException` / `TemporaryTransformException`)
- [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) — pre-freeze additions are recorded there
