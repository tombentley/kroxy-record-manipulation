# manipulation-schema-registry

The Confluent Schema Registry enforcement plugin: reject records whose key or value is not a Confluent-framed,
schema-conformant payload. Enforcement by schema id, at record scope, via a shared registry client.

## What this module does

Two things:

- **SchemaRegistryEnforce** — a record-scope plugin. For each targeted member it checks: the bytes carry the
  Confluent envelope (`0x00` + BE int32 id), the id resolves to a schema in the registry, and the payload conforms
  to that schema (Avro decode / JSON Schema validation). It never edits a record — the outcome is keep or fail.
- **SchemaRegistryClientFactory** — the named service creating the shared `SchemaRegistryClient` (fetch, compile,
  cache, coalesce — the client lives in `manipulation-framing-confluent`). One client (one cache, one HTTP pool)
  per filter definition, shared by every step that names the service. At creation it enumerates the schema
  compilers the proxy runtime has discovered (`SchemaCompiler` plugin type) through the initialization context,
  de-duplicated by class, validates the set (a duplicate (raw type, tree type) capability fails startup naming
  both classes and code sources), wires the filter-wide `compilerDefaults` bound in its own configuration
  (each bound wiring is initialised exactly once — `initialize(config)` → opaque, value-equal token →
  `create(token)` — before the client is returned; the enumerated instance is never used for work) and logs the
  resolved map at startup — one line per flavor loaded: raw type → tree-type token → class → code source →
  wiring (`default`, or the `compilerDefaults` entry that wired it).

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
configure both pieces by implementation name (`SchemaRegistryEnforce`, `SchemaRegistryClientFactory`); nothing
outside this repository consumes their Java types. Class javadocs carry the configuration blocks and semantics.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-01 | Each configured `recordMembers` (list; default `[recordValue]`; `recordKey`/`recordValue` only — `headersWithKey` rejected at configuration time) must carry the Confluent framing, the id must be registered, the payload must conform (Avro decode / JSON Schema); never edits the record. | `SchemaRegistryEnforce`; `SchemaRegistryEnforceTest` |
| FR-SR-02 | Absent members follow `onAbsentMember` (`skip` default / `fail`). | `SchemaRegistryEnforce.Config`; `tombstoneValueWithOnAbsentMemberFailIsRejected` (`manipulation-it`) |
| FR-SR-03 | Framing absence, non-conformance, 404 (its own type, `SchemaNotFoundException`, so a miss is distinguishable from an outage), other 4xx, unusable content and unsupported type are permanent; unreachable/timeout/5xx temporary. | `schema.model.exception` (`manipulation-schema-model`); `SchemaRegistryEnforceTest` failure-arms |
| FR-SR-04 | `SchemaRegistryClientFactory` provides the client as a named service: `url` (base path preserved, query/fragment/userinfo rejected), `basicAuthUserInfo`, `requestTimeout` (2s), `maxCacheEntries` (1024), `negativeCacheTtl` (30s); it enumerates `SchemaCompiler` plugins through the initialization context (de-duplicated by class), validates them as a configuration, logs the resolved map at startup; optional filter-wide `compilerDefaults` (`{plugin, config}` list, strictly bound at parse time): entries naming no loaded compiler or two entries resolving to the same compiler fail startup naming the entry and the loaded names; each bound wiring is initialised exactly once before first use (`initialize(config)` → opaque, value-equal wiring token → `create(token)`); the client holds the wirings read-only and exposes each bound configuration to steps (`SchemaRegistryClient.compilerWiring(String)`, keyed by every name the runtime reported for the bound compiler); unbound compilers run on built-in defaults, are never initialised, and are logged as `wiring: default`. | `SchemaRegistryClientFactory`; `SchemaRegistryClientFactoryTest`, `SchemaRegistryClientBindingTest` |
| UC-3 | Reject produced records that are not framed / schema-conformant. | `SchemaRegistryEnforceIT` (`manipulation-it`); `demo/schema-registry-enforce/` |
| NFR-SEC-01 | Enforcement never triggers outbound requests beyond the configured registry host; registry auth is HTTP Basic; TLS trust from JVM properties. | `JsonSchemaCompiler` (disallow-remote loader, `manipulation-format-json-jackson2`); `SchemaRegistryClientFactory` javadoc |
| FR-PLG-05-adjacent | Tombstone (absent member) handling is per member; a record whose **value** is a tombstone can still fail on its **key**. | `SchemaRegistryEnforce` javadoc |

Collaborates on: FR-SR-05/07 (`manipulation-framing-confluent`; the compiler plugin model and failure types live in `manipulation-schema-model`), FR-SR-06 (`manipulation-format-json-jackson2`), NFR-SAFE-01, FR-ERR-03/04.

## Threat model

**Trusted:** the Proxy User (registry URL, credentials, policies). **Untrusted:** the registry — its every response
is hostile until parsed — and the records flowing through. **Untrusted:** the payload bytes.

| Threat | Mitigation |
|---|---|
| Hostile schema content (zero-byte-element Avro bombs, remote `$ref` hostile JSON Schemas) | Avro: declared-items bound (`avroMaxDecodedItems`, default 1 000 000; `0` disables) + Avro's own `org.apache.avro.limits.*` properties compose; JSON: compile with a loader that refuses all network access — remote `$ref` fails as a content failure, zero outbound requests |
| Registry outage degrades the produce path (every record blocked on HTTP) | Fetches never run on the assembly thread; per-id coalescing; failure is temporary → client retries; `respond` short-circuits with `UNKNOWN_SERVER_ERROR` naming no guilty record |
| Broken-but-immutable schema id hammered per record | 404 + whole-fetch content failures are poison/negative-cached for `negativeCacheTtl`, bounded by `maxCacheEntries`; a flavor that fails to compile is recorded on the positively cached entry and served from it (per (id, flavor), no TTL); transport never cached |
| Registry 4xx (auth misconfig) silently "temporary", causing retry storms | Non-404 4xx is **permanent** (`INVALID_RECORD`) — an auth misconfig fails closed and surfaces immediately instead of retrying forever |
| Non-conformant payload smuggled via framing that looks plausibly valid | Framing check is byte-level (magic + int32); payload must decode fully (Avro trailing-garbage assertion / JSON strict parse) — partial conformance does not pass |
| Credentials leaked via config | HTTP Basic, plaintext in the file — *no mitigation beyond file permissions*; documented loudly |
| Schema id not registered for the *expected subject* (id from a different topic) | **Not checked** — enforcement is by id only; subject-scoped enforcement is a documented limitation (would need a `/schemas/ids/{id}/versions` lookup per id or a topic-aware SPI; tracked, not implemented) |
| Header-carried schema id payloads | **Not supported** — fail closed ("not in Confluent wire format"); magic-byte framing required |
| Plugin misused to rubber-stamp everything (`onAbsentMember: skip` + no members configured) | Plugin rejects empty member list / unknown entries at configuration time; default is strict-ish (`skip` only for *absent* members, not failing ones) |
| Registry serves payload that is valid framed bytes for the wrong id (id confusion) | Payload conformance is checked against **that id's** schema — no cross-id confusion possible; id space is the registry's |

**Not a boundary:** enforcement is by id — the plugin does not verify that the id belongs to the topic's declared
subject. Proxy Users needing that must enforce at the client or wait for subject-scoped enforcement (issue tracker).
**Not a boundary:** `onAbsentMember: skip` on a tombstoned value is a policy choice, not a failure detector —
a strict `fail` is available for key checks.

## Architecture and decisions

- **Record scope, not payload scope — deliberately.** The recast to a payload plugin was rescoped: root placement
  gives one step for `recordMembers: [recordKey, recordValue]` with one shared client/cache, and for
  validation-only pipelines it avoids forcing an extra re-encode on the happy path. Recast + codec-aligned chains
  are a measured decision tracked after the freezing release.
- **One client per filter definition**, shared through the named service — one cache, one compile path, one set of
  failure types across every step.
- **Compilers are enumerated, never hard-coded.** The factory resolves the loaded `SchemaCompiler` plugins
  through the initialization context (the runtime's plugin registry — no `ServiceLoader` in the factory's code),
  de-duplicates by class, and hands the validated set to the client. An enumerated compiler with no bound
  configuration runs on its built-in defaults and is never initialized; unconfigured deployments pay nothing.
  The resolved map (raw type → token → class → code source) is logged at startup, so a Proxy User can see
  exactly which flavor of each format will compile registry schemas.
- **Filter-wide compiler wirings bind at the service** (the `KmsService`/ADR 0021 pattern). `compilerDefaults`
  is a `{plugin, config}` list on the service's own configuration; `plugin` names the SchemaCompiler
  implementation and `config` binds strictly against that plugin's `@Plugin(configType = …)` at parse time —
  an unknown implementation name, an unknown key or a missing `config` fails the configuration parse before
  this factory runs. At creation the factory validates every entry against the loaded compilers (an entry
  naming no loaded compiler, or two entries resolving to the same compiler, fails startup naming the entry and
  the loaded names) and initialises each bound wiring exactly once, in configured order — `initialize(config)`
  produces the opaque, value-equal wiring token, `create(token)` the compiling instance; the enumerated
  (factory) instance is never used for work. The client holds the wirings read-only, keyed by every name the
  runtime reported for the bound compiler (simple and fully qualified spellings resolve the same entry), and
  exposes each bound configuration to steps (`compilerWiring(String)`) so a payload-scope step can translate
  the wiring to `ParseOptions.formatLimits`; the tokens never leave the client. Step-scope replacement is the
  consuming step's concern (same-named entries replace wholesale, never field-wise) and changes nothing here.
  A lone third-party compiler replacing the shipped one for its flavor remains covered by the classpath-ownership
  accepted risk (stated under the framing module's threat model).
- **Fail closed everywhere.** Framing absence → permanent; non-conformance → permanent; registry unreachable →
  temporary; wrong-type compiled artifact → permanent (`compiledAs` throws `RegistryContentException`);
  `onAbsentMember: fail` for strict shops; `skip` for mixed traffic. The plugin never edits.
- **Avro decode bound composes with Avro's own limits.** `avroMaxDecodedItems` bounds array/map elements an Avro
  payload may declare (default 1 000 000; `0` disables) — the walk itself allocates nothing; the bound is what
  stops a tiny payload declaring an unbounded number of zero-byte elements. Avro's `org.apache.avro.limits.*`
  system properties apply in addition.
- **Enforcement is by id.** No subject resolution, no topic awareness, no header ids — documented limitations, not
  oversights.
- **Enforcer never parses a payload twice for its own purposes** — framing + conformance delegate to the
  `AvroSchemaParser` artifact (in `manipulation-format-avro-generic`) and the JSON compiler's `JsonSchemaParser`
  artifact (in `manipulation-format-json-jackson2`) — the same parsers a payload-scope step uses, so plugins and codecs
  share one rulebook.

## Using it

Configure the service, then the plugin — see the class javadocs for the exact YAML, and
[docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) (the SchemaRegistryEnforce section: consumption of
the named service, failure semantics, the limitations above) and the demo in `demo/schema-registry-enforce/`.
Behaviour of the failure split and the cache is documented in `manipulation-framing-confluent`'s README and javadoc.

## See also

- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — the Proxy User's reference
- `manipulation-framing-confluent` — the wire framing and the registry client/cache
- `manipulation-schema-model` — the registry model: ids, tree types, the compiler SPI, entries, failure types
- `manipulation-format-json-jackson2` / `manipulation-format-avro-generic` — the built-in compilers
- `manipulation-spi` — the failure model
