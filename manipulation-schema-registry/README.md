# manipulation-schema-registry

The Confluent Schema Registry enforcement plugin: reject records whose key or value is not a Confluent-framed,
schema-conformant payload. Enforcement by schema id, at record scope, via a shared registry client.

## What this module does

Two things:

- **SchemaRegistryEnforce** — a record-scope plugin. For each targeted member it checks: the bytes carry the
  Confluent envelope (`0x00` + BE int32 id), the id resolves to a schema in the registry, and the payload conforms
  to that schema (Avro decode / JSON Schema validation). It never edits a record — the outcome is keep or fail.
- **SchemaRegistryClientFactory** — the named service creating the shared `SchemaRegistryClient` (fetch, compile,
  cache, coalesce — implemented in `manipulation-framing-confluent`). One client (one cache, one HTTP pool) per
  filter definition, shared by every step that names the service.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Operators
configure both pieces by implementation name (`SchemaRegistryEnforce`, `SchemaRegistryClientFactory`); nothing
outside this repository consumes their Java types. Class javadocs carry the configuration blocks and semantics.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-01 | Each configured `recordMembers` (list; default `[recordValue]`; `recordKey`/`recordValue` only — `headersWithKey` rejected at configuration time) must carry the Confluent framing, the id must be registered, the payload must conform (Avro decode / JSON Schema); never edits the record. | `SchemaRegistryEnforce`; `SchemaRegistryEnforceTest` |
| FR-SR-02 | Absent members follow `onAbsentMember` (`skip` default / `fail`). | `SchemaRegistryEnforce.Config`; `tombstoneValueWithOnAbsentMemberFailIsRejected` (`manipulation-it`) |
| FR-SR-03 | Framing absence, non-conformance, 404, other 4xx, unusable content and unsupported type are permanent; unreachable/timeout/5xx temporary. | `registry.exception` (`manipulation-framing-confluent`); `SchemaRegistryEnforceTest` failure-arms |
| FR-SR-04 | `SchemaRegistryClientFactory` provides the client as a named service: `url` (base path preserved, query/fragment/userinfo rejected), `basicAuthUserInfo`, `requestTimeout` (2s), `maxCacheEntries` (1024), `negativeCacheTtl` (30s). | `SchemaRegistryClientFactory`; `SchemaRegistryClientFactoryTest` |
| UC-3 | Reject produced records that are not framed / schema-conformant. | `SchemaRegistryEnforceIT` (`manipulation-it`); `demo/schema-registry-enforce/` |
| NFR-SEC-01 | Enforcement never triggers outbound requests beyond the configured registry host; registry auth is HTTP Basic; TLS trust from JVM properties. | `JsonSchemaCompiler` (disallow-remote loader); `SchemaRegistryClientFactory` javadoc |
| FR-PLG-05-adjacent | Tombstone (absent member) handling is per member; a record whose **value** is a tombstone can still fail on its **key**. | `SchemaRegistryEnforce` javadoc |

*Corrected wordings:* FR-SR-01's "key/value only" reflects the built-in rejection of `headersWithKey` at
configuration time (header-framed ids land with the header-framing work — see issue tracker). FR-SR-03's "404" is
its own type (`SchemaNotFoundException`, permanent) so callers distinguish a miss from an outage.

Collaborates on: FR-SR-05/06/07 (implemented in `manipulation-framing-confluent`), NFR-SAFE-01, FR-ERR-03/04.

## Threat model

**Trusted:** the operator (registry URL, credentials, policies). **Untrusted:** the registry — its every response
is hostile until parsed — and the records flowing through. **Untrusted:** the payload bytes.

| Threat | Mitigation |
|---|---|
| Hostile schema content (zero-byte-element Avro bombs, remote `$ref` hostile JSON Schemas) | Avro: declared-items bound (`avroMaxDecodedItems`, default 1 000 000; `0` disables) + Avro's own `org.apache.avro.limits.*` properties compose; JSON: compile with a loader that refuses all network access — remote `$ref` fails as a content failure, zero outbound requests |
| Registry outage degrades the produce path (every record blocked on HTTP) | Fetches never run on the assembly thread; per-id coalescing; failure is temporary → client retries; `respond` short-circuits with `UNKNOWN_SERVER_ERROR` naming no guilty record |
| Broken-but-immutable schema id hammered per record | 404 + content failures are poison/negative-cached for `negativeCacheTtl`, bounded by `maxCacheEntries`; transport never cached |
| Registry 4xx (auth misconfig) silently "temporary", causing retry storms | Non-404 4xx is **permanent** (`INVALID_RECORD`) — an auth misconfig fails closed and surfaces immediately instead of retrying forever |
| Non-conformant payload smuggled via framing that looks plausibly valid | Framing check is byte-level (magic + int32); payload must decode fully (Avro trailing-garbage assertion / JSON strict parse) — partial conformance does not pass |
| Credentials leaked via config | HTTP Basic, plaintext in the file — *no mitigation beyond file permissions*; documented loudly |
| Schema id not registered for the *expected subject* (id from a different topic) | **Not checked** — enforcement is by id only; subject-scoped enforcement is a documented limitation (would need a `/schemas/ids/{id}/versions` lookup per id or a topic-aware SPI; tracked, not implemented) |
| Header-carried schema id payloads | **Not supported** — fail closed ("not in Confluent wire format"); magic-byte framing required |
| Plugin misused to rubber-stamp everything (`onAbsentMember: skip` + no members configured) | Plugin rejects empty member list / unknown entries at configuration time; default is strict-ish (`skip` only for *absent* members, not failing ones) |
| Registry serves payload that is valid framed bytes for the wrong id (id confusion) | Payload conformance is checked against **that id's** schema — no cross-id confusion possible; id space is the registry's |

**Not a boundary:** enforcement is by id — the plugin does not verify that the id belongs to the topic's declared
subject. Operators needing that must enforce at the client or wait for subject-scoped enforcement (issue tracker).
**Not a boundary:** `onAbsentMember: skip` on a tombstoned value is a policy choice, not a failure detector —
a strict `fail` is available for key checks.

## Architecture and decisions

- **Record scope, not payload scope — deliberately.** The recast to a payload plugin was rescoped: root placement
  gives one step for `recordMembers: [recordKey, recordValue]` with one shared client/cache, and for
  validation-only pipelines it avoids forcing an extra re-encode on the happy path. Recast + codec-aligned chains
  are a measured decision tracked post-0.1.0.
- **One client per filter definition**, shared through the named service — one cache, one compile path, one set of
  failure types across every step.
- **Fail closed everywhere.** Framing absence → permanent; non-conformance → permanent; registry unreachable →
  temporary; wrong-type compiled artifact → permanent (`compiledAs` throws `RegistryContentException`);
  `onAbsentMember: fail` for strict shops; `skip` for mixed traffic. The plugin never edits.
- **Avro decode bound composes with Avro's own limits.** `avroMaxDecodedItems` bounds array/map elements an Avro
  payload may declare (default 1 000 000; `0` disables) — the walk itself allocates nothing; the bound is what
  stops a tiny payload declaring an unbounded number of zero-byte elements. Avro's `org.apache.avro.limits.*`
  system properties apply in addition.
- **Enforcement is by id.** No subject resolution, no topic awareness, no header ids — documented limitations, not
  oversights.
- **Enforcer never parses a payload twice for its own purposes** — framing + conformance delegate to the shared
  `SchemaValidation` helpers (see `manipulation-framing-confluent`), so plugins and codecs share one rulebook.

## Using it

Configure the service, then the plugin — see the class javadocs for the exact YAML, and
[docs/operator-reference.adoc](../docs/operator-reference.adoc) (the SchemaRegistryEnforce section: consumption of
the named service, failure semantics, the limitations above) and the demo in `demo/schema-registry-enforce/`.
Behaviour of the failure split and the cache is documented in `manipulation-framing-confluent`'s README and javadoc.

## Testing

`SchemaRegistryEnforceTest` (failure-arm table, absent-member policies, tombstones), `SchemaRegistryEnforceBatchTest`
(multi-member), `SchemaRegistryEnforceBindingTest` (binding strictness), `SchemaRegistryClientFactoryTest`
(URL validation, defaults, base-path preservation), `ServiceRegistrationTest`; `SchemaRegistryEnforceIT` (in-VM
Kafka + mock registry) and `demo/schema-registry-enforce/` for the live run. Run `mvn verify -pl manipulation-schema-registry`.

## See also

- [docs/operator-reference.adoc](../docs/operator-reference.adoc) — the operator's reference
- `manipulation-framing-confluent` — the client, cache, compilers and validation helpers
- `manipulation-spi` — the failure model
