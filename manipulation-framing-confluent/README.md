# manipulation-framing-confluent

The shared library for the Confluent framing family: wire framing, the schema-registry client and cache, schema
compilers and shared validation helpers. A library, not a plugin — no user configures anything in this module.

## What this module does

`manipulation-framing-confluent` carries everything that speaks Confluent-framed payloads
(magic byte `0x00` + big-endian int32 schema id + payload). It is the home of the registry client (fetch, compile,
cache, coalesce), the compiled-schema container (`SchemaEntry`), the pluggable compilers (`SchemaCompiler`;
built-in Avro and JSON Schema), the validation helpers (`SchemaValidation`) used by the enforcer and by any future
framed plugin, and the shared failure types layered on the SPI's permanent/temporary model.

Deliberately **not** in it: no codecs (they belong to format modules, `format → framing` never the reverse),
no header-carried schema id (lands here as a class when a consumer exists), no Confluent-specific registry API
(Apicurio ccompat is the same `/schemas/ids/{id}` surface — configuration only), and no AWS Glue (a different
family — would be `manipulation-framing-glue` if ever committed).

## Public API

**Internal to this project; deliberately unfrozen.** The Confluent family churns (framing variants, cache tuning,
failure typing) and this module tracks it — do not link against it from outside this repository expecting stability.
It carries no Kroxylicious dependency at all, so the proxy is not required to run it.

Javadoc is the contract — the four packages document it: `framing` (the envelope), `registry` (the client, the
container, the compilers), `registry.exception` (the failure types) and `validate` (decode/validate helpers).

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-05 | Client caches compiled schemas per id without TTL (LRU-bounded, positive entries); 404s and content failures are cached for `negativeCacheTtl` (poison entries); transport failures are never cached; concurrent fetches per id coalesce onto one HTTP request. | `SchemaRegistryClient`; `SchemaRegistryClientTest#concurrentCallersForOneUncachedIdCoalesceIntoOneFetch` |
| FR-SR-06 | JSON Schemas compile per `$schema` (drafts 4/6/7/2019-09/2020-12; absent → 2020-12; unrecognised → content failure); remote `$ref`s are never fetched. | `JsonSchemaCompiler`; `jsonSchemaWithRemoteRefNeverFetchesIt` |
| FR-SR-07 | Additional schema types plug in as `SchemaCompiler` via `ServiceLoader`; built-ins always win their own raw type. | `SchemaCompiler`, `SchemaRegistryClient`; `JsonSchemaCompilerTest`/`AvroSchemaCompilerTest` |
| FR-SR-03 | Content failures are permanent (`RegistryContentException`), transport failures temporary (`RegistryUnavailableException`), 404 permanent-but-own-type (`SchemaNotFoundException`); categorisation never diverges between client, validation and consumers. | `registry.exception` package; `registryOutageYieldsUnknownServerError` (`manipulation-it`) |
| FR-SR-04 | `SchemaRegistryClientFactory` (plugin module) supplies the client as a named service; this module implements it. Base-path URLs preserved; auth is HTTP Basic only; TLS trust from JVM properties. | `SchemaRegistryClient`; factory config javadoc (`manipulation-schema-registry`) |
| NFR-PERF-02 | Registry fetch and compile run on an internal executor, never the calling thread; the calling thread is never blocked. | `SchemaRegistryClient`; `schemaForIdAsync` |
| NFR-SEC-01 | Registry-served schemas never trigger outbound requests; auth is HTTP Basic; TLS trust from JVM properties. | `JsonSchemaCompiler` (disallow-remote loader), `SchemaRegistryClientFactory` javadoc |
| UC-3 | Registry-framed, schema-conformant enforcement (enforcer lives in `manipulation-schema-registry`). | `SchemaRegistryEnforceIT` |

*Corrected wordings:* FR-SR-06's "drafts 4–2020-12" is the networknt 1.5.9 detector set, not a continuous range;
unrecognised `$schema` is a content failure, not a silent default. FR-SR-05 additionally relies on two undocumented
bounds the gist missed: negative *and poison* entries count toward `maxCacheEntries`, and a cached in-flight
`CompletableFuture` *is* the entry, so a hot broken id costs one fetch per `negativeCacheTtl`.

Collaborates on: FR-SR-01/02 (the enforcer consumes everything here), NFR-DEP-01.

## Threat model

**Trusted:** the operator (registry URL, credentials, cache sizes). **Untrusted:** the schema registry — every
response it produces is hostile until parsed — and the payload bytes flowing through. **Semi-trusted:** nothing;
the module is a pure library with no ambient authority beyond HTTP to one configured host.

| Threat | Mitigation |
|---|---|
| Registry serves hostile schema (zip-bomb Avro, gigantic JSON Schema, `$ref` to internal service / cloud metadata) | Avro: per-call `GenericDatumReader` + declared-items bound (see `manipulation-schema-registry`'s `avroMaxDecodedItems`); JSON: compile with `FAIL_ON_TRAILING_TOKENS` + strict duplicate-key rejection + a loader that refuses **every** external resource — remote `$ref`s fail as content failures, zero outbound requests ever |
| Registry outage / 5xx storm → every record waits on HTTP | Fetches run on an internal executor (never the assembly thread); concurrent callers per id coalesce; transport failures are never cached — an outage surfaces immediately as temporary failures, not as a backlog |
| Hot topic references an immutable-but-broken id → stampede | Poison caching: content failures are cached for `negativeCacheTtl` (default 30s; `0s` disables), bounded by `maxCacheEntries`; same LRU discipline as positive entries |
| Registry lies about the raw type (e.g. `Avro` vs `AVRO` vs `avro`) | Raw type string matched case-insensitively at fetch time; built-ins win their raw type; unknown types yield an uncompiled entry — every consumer fails permanent, naming the raw type |
| Registry serves AVRO payload with trailing garbage that sneaks past decoders | Trailing-garbage assertion: Avro must decode to exhaustion or it's a content failure; JSON parse is `FAIL_ON_TRAILING_TOKENS` strict |
| Registry returns an SSRF-triggering schema that makes the proxy fetch URLs | Never: the JSON compiler's loader refuses all network access; pinned by `jsonSchemaWithRemoteRefNeverFetchesIt` — zero outbound requests at compile time **and** at validation time |
| Credentials in proxy config | HTTP Basic only, stored plaintext in the config file — *no mitigation beyond file permissions*; documented; TLS trust via JVM `javax.net.ssl.*` properties, not configuration |
| Registry "id looks valid but content is for a different type" (type confusion) | `SchemaEntry` is an open container: `compiledAs(Class<T>)` throws `RegistryContentException` naming the expected and actual artifact classes — wrong-kind reads fail closed |
| Cache growth (registry flooding with distinct ids) | LRU bound (`maxCacheEntries`, default 1024) covers positive, in-flight, negative and poison entries alike |
| Registry impersonation (DNS/host spoofing of `url`) | http/https scheme + explicit host required; userinfo, query and fragment rejected at bind time; base path preserved (e.g. Apicurio ccompat) — the client trusts the JVM's TLS stack, nothing else |
| Framed-but-huge payload carried into Avro decode | Payload must decode to exhaustion; decode-limit interactions documented; `SchemaValidation` never allocates the payload's declared giant structures — the enforcer-side `avroMaxDecodedItems` bounds declared element counts |

**Not a boundary:** no integrity of the schema content beyond "this parses as this type" — a *valid* but
attacker-chosen schema is still a valid schema. **Not a boundary:** the registry URL is operator-chosen; pointing
it at a hostile host yields failure, not compromise — the module fetches over HTTP(S) with Basic auth and parses
strictly, and reaches no other host.

## Architecture and decisions

- **Module per framing family.** Family = shared envelope + shared registry identity. Confluent is one module;
  Apicurio ccompat / native v3 are the same `CONFLUENT_PAYLOAD` framing (configuration, never a class); the
  legacy v2 8-byte envelope is deliberately unsupported (fail closed, documented migration path); AWS Glue would
  be a separate module if ever committed (different envelope, SigV4, schema model).
- **Framing is wire-only.** `ConfluentFraming` never touches network, registry or cache; a short buffer or wrong
  magic is "not framed" — `null` from `read`, not an error. *Corrupt* framing is indistinguishable from content
  and is judged downstream.
- **Open container for compiled schemas.** `SchemaEntry` holds `{schemaId, rawSchemaType (verbatim), @Nullable
  compiled}`; `compiledAs(Class<T>)` is the only way in. No enum, no per-type fields — a new schema type is a
  registrant (`SchemaCompiler`), not a code path. Built-ins (`AvroSchemaCompiler`, `JsonSchemaCompiler`) ship
  in-module until format modules grow framed codecs.
- **Compile once, cache forever.** Ids are immutable in the registry; compilation happens at fetch time, never at
  record time. The in-flight `CompletableFuture` *is* the cache entry — coalescing is structural, not a lock.
- **One rule, one home.** Validation helpers co-locate with `SchemaEntry` deliberately (splitting would invert the
  format→framing dependency direction); every consumer applies the same rules.
- **Codec shells live in format modules, not here** — `format → framing`, never the reverse. Tags widen the int32
  id to `Long` — do not "fix" the type.
- **`SchemaRegistryClient.close()` shuts down the fetch executor**; in-flight fetches run to completion and
  complete their stages; no new fetches are accepted.

## Using it

Declare a normal-scope dependency on `manipulation-framing-confluent` and co-install `org.apache.avro:avro` and
`com.networknt:json-schema-validator` — they are not on the proxy's classpath. `jackson-databind` is `provided`;
the proxy supplies it at runtime. Obtain a `SchemaRegistryClient` through the `SchemaRegistryClientFactory` named
service (see `manipulation-schema-registry`) — do not create one per record. Compile-at-fetch is the contract:
if the registry is unreachable, the failure is temporary by design.

## Testing

`ConfluentFramingTest` (golden-wire round-trip, slice semantics), `SchemaRegistryClientTest` (caching, coalescing,
poison/negative/LRU, URL validation, `negativeCacheTtl: 0`, base-path preservation), `SchemaEntryTest`,
`JsonSchemaCompilerTest` / `AvroSchemaCompilerTest` (dialect matrix, remote `$ref`, trailing garbage),
`SchemaValidationTest`. Run `mvn verify -pl manipulation-framing-confluent`. No network is required — the tests
stand up an in-process mock registry.

## See also

- [docs/operator-reference.adoc](../docs/operator-reference.adoc) — the enforcer section (what operators see)
- `manipulation-schema-registry` — the enforcer plugin and the named service factory
- `manipulation-spi` — the failure model these exceptions subclass
