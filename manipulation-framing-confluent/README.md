# Record Manipulation — Confluent framing family

The shared library for the Confluent framing family: plugins and codecs that speak
Confluent Schema Registry-framed payloads (the magic-byte envelope with a 32-bit schema id).

This is a **library module**, not a plugin and not part of the frozen SPI. It is unfrozen:
it may change in minor releases while the framing family is built out. It carries no
Kroxylicious dependency at all — the proxy is not required to run it, and it does not
reference the record engine.

## What is in it

| Package | Contents |
|---|---|
| `framing` | `ConfluentFraming` — the wire envelope: magic byte (`0x00`), big-endian int32 schema id, payload verbatim. `read` / `write` / `require`; a `Frame` slice view that shares memory with the source buffer. Wire-only: never touches the network, a registry or a cache. |
| `registry` | `SchemaEntry` — an open container for a schema fetched from a registry: the schema id, the registry-reported raw type verbatim (string dispatch, never an enum), and an opaque compiled artifact read only through `compiledAs(Class<T>)`. `SchemaCompiler` is the open extension point — a new registry schema type is a registrant, not a code path — matched against the raw type case-insensitively at fetch time. `AvroSchemaCompiler` and `JsonSchemaCompiler` are the built-ins (Avro via `Schema.Parser`; JSON Schema with the dialect taken from `$schema`, defaulting to 2020-12 when absent, compiled against a factory whose loader refuses every external resource — no outbound request is ever made, at compile time or at validation time). A raw type with no compiler fails every consumer permanent, naming the raw type. `SchemaRegistryClient` — the shared HTTP(S) client: fetches by id, compiles at fetch time, caches — positive entries without a TTL, negative (404) and poison (content-failure) entries for `negativeCacheTtl`, all bounded by `maxCacheEntries`. |
| `registry.exception` | The shared failure types: `RegistryContentException` (permanent — unusable content), `RegistryUnavailableException` (temporary — reachability only), `SchemaResolvingException` (temporary — a codec read a cold id; carries `schemaId`), `SchemaNotFoundException` (permanent — well-formed HTTP 404). Built on the SPI's sealed failure model. |
| `validate` | `SchemaValidation` — decode-validate for Avro (per-call `GenericDatumReader`; trailing garbage is a failure) and validate for JSON (strict parse, `FAIL_ON_TRAILING_TOKENS`; remote `$ref`s are never fetched — a schema with one fails as a content failure, "not allowed to be loaded"). Either returns `List<String>` problems or throws `RegistryContentException` — callers pick. |

## What is deliberately *not* in it

- **No codecs.** `PayloadCodec` implementations live in their encoding's format modules
  (e.g. `manipulation-format-json-jackson2`, `manipulation-format-avro-generic`), added
  when a consumer exists. Module dependencies run format → framing, never the reverse.
- **No fetch coalescing (yet).** The registry client and its LRU cache are here now
  (positive, negative (404) and poison (content-failure) entries, all bounded by
  `maxCacheEntries` and counting toward it; negative and poison entries expire after
  `negativeCacheTtl`). Schema fetch and compile on an internal executor with coalescing
  land here next (plan V6); until then fetches block the calling thread.
- **No header-carried schema id** framing. It lands here as an additional parameterized
  class when it is needed (issue D) — same family, never a module of its own.
- **No Confluent-specific registry API.** Apicurio ccompat (and a native v3 URL) is
  *configuration*: ccompat serves the identical 4-byte `CONFLUENT_PAYLOAD` framing and the
  `/schemas/ids/{id}` surface (ids are the `contentId` by default; `globalId` for v2-era
  data). The Apicurio v2 8-byte envelope is a different, incompatible framing and is
  deliberately unsupported (see G6 in `plan-spis.md`).
- **AWS Glue** is a *different family* (envelope, AWS SDK/SigV4, schema model) and would be
  its own module, only if/when committed (`manipulation-framing-glue`).

## Using it

Declare a dependency on `manipulation-framing-confluent` (normal scope) and co-install
`org.apache.avro:avro` and `com.networknt:json-schema-validator` — they are not on the
proxy's classpath. `jackson-databind` is `provided`; the proxy supplies it at runtime.

Dependency direction is fixed: format modules (codecs) and plugin modules depend on this
module; this module never depends on them.
