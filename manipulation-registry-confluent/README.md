# manipulation-registry-confluent

The shared library for the Confluent framing family: wire framing, the schema-registry client/cache and the
named-service factory that hands that client to the proxy's plugins. A library, not a plugin itself — no user
configures anything in this module.

## What this module does

`manipulation-registry-confluent` carries everything that speaks Confluent-framed payloads: the wire
framing itself (`ConfluentFraming` for the magic-byte envelope — one `0x00` byte, a big-endian int32
schema id, then the payload; `HeaderFraming` for the header-carried id — a signed big-endian integer in a
record header, 4- or 8-byte width, member's bytes exactly the payload), the registry client
(fetch, compile, cache, coalesce), and the named-service factory (`SchemaRegistryClientFactory`) that creates
the client from the filter's `services:` configuration, enumerating the proxy runtime's plugin registry for
the schema compilers and validating the loaded set. It performs no discovery of its own — the compilers are
supplied to the client as a resolved `SchemaCompilers` by the caller (the factory).

Deliberately **not** in it: the registry *model* — typed schema ids, tree types, the compiler SPI, the
per-flavor container, the shared failure types — lives in `manipulation-core`; the built-in
compilers (Avro, JSON Schema) live in the format modules (`manipulation-format-avro-generic`,
`manipulation-format-json-jackson2`); the validation plugin lives in `manipulation-steps`. No codecs (they
belong to format modules, `format → framing` never the reverse), no Confluent-specific registry API
(Apicurio ccompat is the same `/schemas/ids/{id}` surface — configuration only), and no AWS Glue (a different
family — would be a `manipulation-registry-glue`-style module if ever committed). Confluent Platform
8.1.1+'s 16-byte schema GUID headers are a different framing family with a different registry API; they are
deliberately not served here.

## Public API

**Internal to this project; deliberately unfrozen.** The Confluent family churns (framing variants, cache tuning,
failure typing) and this module tracks it — do not link against it from outside this repository expecting stability.
It carries no Kroxylicious dependency at all, so the proxy is not required to run it.

Javadoc is the contract — the two packages document it: `framing` (the envelope) and `registry`
(the client and the factory). The failure types are `manipulation-core`'s `core.error`.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-04 | `SchemaRegistryClientFactory` supplies the client as a named service (`url` base path preserved, `basicAuthUserInfo` HTTP Basic only, `requestTimeout` 2s, `maxCacheEntries` 1024, `negativeCacheTtl` 30s; optional filter-wide `compilerDefaults`). | `SchemaRegistryClientFactory`; `SchemaRegistryClientFactoryTest`, `SchemaRegistryClientBindingTest` |
| FR-SR-05 | Client caches fetched entries per id without TTL (LRU-bounded, positive entries); 404s and whole-fetch content failures are cached for `negativeCacheTtl` (poison entries — a flavor that fails to compile is recorded on the positively cached entry and served from it, per (id, flavor), no TTL); negative *and poison* entries count toward `maxCacheEntries`, and a cached in-flight `CompletableFuture` *is* the entry, so a hot broken id costs one fetch per `negativeCacheTtl`; transport failures are never cached; concurrent fetches per id coalesce onto one HTTP request. | `SchemaRegistryClient`; `SchemaRegistryClientTest#concurrentCallersForOneUncachedIdCoalesceIntoOneFetch` |
| FR-SR-07 (collaborates) | Compilers are discovered by the proxy runtime's plugin registry and supplied to the client resolved (`SchemaCompilers`) — no `ServiceLoader` anywhere in this module; the loaded set is validated as a configuration (duplicate (raw type, tree type) capability fails naming both classes and code sources; tokens unique across loaded compilers). Filter-wide `compilerDefaults` bound at the factory's configuration are initialised exactly once per wiring before the client is returned (`initialize` → opaque, value-equal token → `create`); the resolved set carries the created (wired) instances, never the enumerated singletons; the wirings are held read-only by the client — keyed by every implementation name reported for a bound compiler — and exposed to steps (`SchemaRegistryClient.compilerWiring(String)`); unbound compilers run on built-in defaults and are never initialised. | `SchemaCompilers` (`manipulation-core`); `SchemaRegistryClient`, `SchemaRegistryClientFactory`; `SchemaRegistryClientFactoryTest` |
| FR-SR-03 | Content failures are permanent (`RegistryContentException`), transport failures temporary (`RegistryUnavailableException`), 404 permanent-but-own-type (`SchemaNotFoundException`); categorisation never diverges between client, validation and consumers. | `core.error` (`manipulation-core`); `registryOutageYieldsUnknownServerError` (`manipulation-it`) |
| NFR-PERF-02 | Registry fetch and compile run on an internal executor, never the calling thread; the calling thread is never blocked. | `SchemaRegistryClient`; `schemaForIdAsync` |
| NFR-SEC-01 (collaborates) | Registry-served schemas never trigger outbound requests from this module; auth is HTTP Basic; TLS trust from JVM properties. The compilers (the network-activity-capable party) enforce their own no-remote-`$ref` rule — see the format modules' READMEs. | `SchemaRegistryClient`; `JsonSchemaCompiler` (`manipulation-format-json-jackson2`) |
| UC-3 | Registry-framed, schema-conformant validation (the validation plugin lives in `manipulation-steps`). | `SchemaValidationIT` |

Collaborates on: FR-SR-01/02 (the validation plugin consumes everything here), FR-SR-06 (dialect rules live with
`JsonSchemaCompiler`, `manipulation-format-json-jackson2`), NFR-DEP-01. The header-framing wire primitives
(`HeaderFraming`) and `ConfluentFraming.encodeId` are exercised by `HeaderFramingTest`; they land with the
framing-pipeline work (ADR 0027).

## Threat model

**Trusted:** the Proxy User (registry URL, credentials, cache sizes) and the classpath plugins it owns — the
enumerated compilers included. **Untrusted:** the schema registry — every response it produces is hostile until
parsed — and the payload bytes flowing through.

| Threat | Mitigation |
|---|---|
| Registry serves hostile schema (zip-bomb Avro, gigantic JSON Schema, compile-time CPU exhaustion) | Compilation runs at fetch time, once per (id, flavor), on the client's daemon executor — never the record path; a failing flavor is recorded on the entry (fail closed for that flavor, other flavors unaffected); JDK stack-depth bounds compiler recursion; bounding hostile-schema *compile cost* beyond that has **no mitigation** (accepted: classpath ownership is the Proxy User's, and compile happens at most once per id+flavor per cache lifetime) |
| Registry outage / 5xx storm → every record waits on HTTP | Fetches run on an internal executor (never the assembly thread); concurrent callers per id coalesce; transport failures are never cached — an outage surfaces immediately as temporary failures, not as a backlog |
| Hot topic references an immutable-but-broken id → stampede | Whole-fetch content failures (malformed body, non-404 4xx) are poison-cached for `negativeCacheTtl` (default 30s; `0s` disables), bounded by `maxCacheEntries`; a flavor that fails to compile is recorded on the positively cached entry and served from it without recompiling (per (id, flavor)) |
| Registry lies about the raw type (e.g. `Avro` vs `AVRO` vs `avro`) | Raw type string matched case-insensitively at fetch time; unknown types yield an unsupported entry — every consumer fails permanent, naming the raw type |
| Registry returns an SSRF-triggering schema that makes the proxy fetch URLs | **Not this module's layer** — the JSON compiler's loader refuses all network access; the Avro parser resolves nothing remote; pinned by `remoteRefIsNotFetchedAtCompileTime` / `jsonSchemaWithRemoteRefNeverFetchesIt` (`manipulation-format-json-jackson2`) — zero outbound requests at compile time **and** at validation time |
| Credentials in proxy config | HTTP Basic only, stored plaintext in the config file — *no mitigation beyond file permissions*; documented; TLS trust via JVM `javax.net.ssl.*` properties, not configuration |
| Registry "id looks valid but content is for a different type" (type confusion) | `SchemaEntry` is an open container: `compiledAs(Class<T>, TreeType)` throws `RegistryContentException` naming the flavor — wrong-kind and failed-flavor reads fail closed |
| Cache growth (registry flooding with distinct ids) | LRU bound (`maxCacheEntries`, default 1024) covers positive, in-flight, negative and poison entries alike |
| Registry impersonation (DNS/host spoofing of `url`) | http/https scheme + explicit host required; userinfo, query and fragment rejected at bind time; base path preserved (e.g. Apicurio ccompat) — the client trusts the JVM's TLS stack, nothing else |
| Framed-but-huge payload carried into Avro decode | Payload must decode to exhaustion (see `AvroSchemaParser`, `manipulation-format-avro-generic`); the pre-flight walk allocates nothing proportional to declared giant structures — the declared-items bound lives on `ReadAvro` |
| Header-framed member carries a garbage-length or absent id header | `HeaderFraming.read` fails permanent naming the header, its width and what is expected — never the header's bytes; a missing, null-valued or duplicated-first occurrence is the same class of failure (first occurrence wins for reads; the boundary rewrite is uniform) |

**Not a boundary:** no integrity of the schema content beyond "this parses as this type" — a *valid* but
attacker-chosen schema is still a valid schema. **Not a boundary:** the registry URL is Proxy User-chosen; pointing
it at a hostile host yields failure, not compromise — the module fetches over HTTP(S) with Basic auth and parses
strictly, and reaches no other host. Classpath ownership — including which compiler plugins are loaded at all —
is the top-level accepted risk of the plugin architecture (a lone third-party compiler replaces the shipped
behaviour for its flavor).

## Architecture and decisions

- **Module per framing family.** Family = shared envelope + shared registry identity. Confluent is one module;
  Apicurio ccompat / native v3 are the same `CONFLUENT_PAYLOAD` framing (configuration, never a class); the
  legacy v2 8-byte envelope is deliberately unsupported (fail closed, documented migration path); AWS Glue would
  be a separate module if ever committed (different envelope, SigV4, schema model).
- **The registry model lives downstream.** `SchemaEntry`, `SchemaCompilers`, `SchemaId`/`TreeType`, the compiler
  SPI and the failure types are `manipulation-core`'s — this module *speaks* them. Dependency direction:
  core ← framing ← plugin; format modules depend on core, never on framing.
- **Framing is wire-only.** `ConfluentFraming` never touches network, registry or cache; a short buffer or wrong
  magic is "not framed" — `null` from `read`, not an error. *Corrupt* framing is indistinguishable from content
  and is judged downstream. `HeaderFraming` is equally wire-only: it reads one header occurrence's bytes
  (the caller selects it — first occurrence wins) and encodes an id back; missing, null-valued or wrong-length
  occurrences are permanent failures naming the header, never its bytes.
- **Compile once at fetch time, per flavor.** The entry carries per-flavor outcomes; a failed flavor is recorded
  as failed (permanent) while other flavors of the same id are served normally; the entry is cached once, by id
  (wire-primitive key). Poisoned flavors therefore never recompile — a `compile()` that threw anything —
  `RuntimeException`, or `StackOverflowError` — is recorded, not retried, until LRU eviction.
- **No discovery here.** The named-service factory enumerates the runtime's plugin registry and hands this client
  the resolved, validated `SchemaCompilers`. A raw type with no loaded compiler yields an unsupported entry —
  every consumer fails permanent, naming the raw type.
- **Compile-at-fetch is the contract.** If the registry is unreachable, the failure is temporary by design;
  nothing is compiled at record time.
- **`SchemaRegistryClient.close()` shuts down the fetch executor**; in-flight fetches run to completion and
  complete their stages; no new fetches are accepted.

## Using it

Declare a normal-scope dependency on `manipulation-registry-confluent`. The schema compilers are **not**
dependencies of this module — deploy the format modules you need alongside it (`manipulation-format-avro-generic`,
`manipulation-format-json-jackson2`; see `manipulation-docs/proxy-user-reference.adoc` / `manipulation-docs/_modules/proc-installing.adoc`
for the co-install list). `jackson-databind` is `provided`; the proxy supplies it at runtime. Obtain a
`SchemaRegistryClient` through the `SchemaRegistryClientFactory` named service — do not create one per record.

## See also

- [manipulation-docs/proxy-user-reference.adoc](../manipulation-docs/proxy-user-reference.adoc) — the SchemaValidation section (what Proxy Users see)
- `manipulation-core` — the registry model (ids, tree types, compilers, entries, failure types) and the validation plugin
- [manipulation-docs/spi-compatibility.adoc](../manipulation-docs/spi-compatibility.adoc) — the freeze policy
