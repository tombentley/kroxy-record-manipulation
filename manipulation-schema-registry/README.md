# manipulation-schema-registry

The Confluent Schema Registry validation plugin: reject record members whose payloads are not
Deframed, schema-conformant bytes. Validation by schema id, at payload scope, via a shared registry client.

## What this module does

Two things:

- **SchemaRegistryValidate** — a payload-scope plugin, nested in an `ApplyTo` step targeting `recordKey` and/or `recordValue`, behind a `Deframe` step in the same pipeline. For each member it checks: the member carries its schema identity (a `Deframe` step ran — a member that was not deframed fails permanently naming the missing step), the id resolves to a schema in the registry, and the payload conforms to that schema (Avro structural validation of the carried tree — a bounded re-decode only for a member that is not one of ours / JSON Schema validation of the carried tree). An absent member (`Payload.Null`) passes through reference-identical without inspection — tombstones transit by default; a zero-byte member (`Payload.Empty`) is not conformant and fails. It never edits a member — the outcome is reference-identical pass or failure. It may bind its own per-step `compilerDefaults` block (a sibling of `service:`, same `{plugin, config}` shape as the service's filter-wide block) — see the wirings bullet under Architecture and decisions.
- **SchemaRegistryClientFactory** — the named service creating the shared `SchemaRegistryClient` (fetch, compile, cache, coalesce — the client lives in `manipulation-framing-confluent`). One client (one cache, one HTTP pool) per filter definition, shared by every step that names the service. At creation it enumerates the schema compilers the proxy runtime has discovered (`SchemaCompiler` plugin type) through the initialization context, de-duplicates by class, validates the set (a duplicate (raw type, tree type) capability fails startup naming both classes and code sources), wires the filter-wide `compilerDefaults` bound in its own configuration (each bound wiring is initialised exactly once — `initialize(config)` → opaque, value-equal token → `create(token)` — before the client is returned; the enumerated instance is never used for work) and logs the resolved map at startup — one line per flavor loaded: raw type → tree-type token → class → code source → wiring (`default`, or the `compilerDefaults` entry that wired it).

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
configure both pieces by implementation name (`SchemaRegistryValidate`, `SchemaRegistryClientFactory`); nothing
outside this repository consumes their Java types. Class javadocs carry the configuration blocks and semantics.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-01 | A member targeted by the enclosing `ApplyTo` step must have been deframed, the carried id must be registered, the payload must conform (Avro tree check / JSON Schema); never edits the member. Key and value are checked by separate `ApplyTo` steps. | `SchemaRegistryValidate`; `SchemaRegistryValidateTest` |
| FR-SR-02 | Absent members transit unchanged by default (pass-through, reached by composition); failing them is opt-in by composing a `FailOnNull` gate in the pipeline; zero-byte members fail with `SchemaConformanceException`. | `SchemaRegistryValidateTest` (`nullMemberIsReturnedReferenceIdenticalWithoutAnyRegistryCall`, `emptyMemberFailsWithSchemaConformanceExceptionWithoutAnyRegistryCall`); `SchemaRegistryValidateIT` (default and gate cases) |
| FR-SR-03 | A member that was not deframed (no schema identity — fails permanently naming the missing step), non-conformance, 404 (its own type, `SchemaNotFoundException`, so a miss is distinguishable from an outage), other 4xx, unusable content and unsupported type are permanent; unreachable/timeout/5xx temporary. | `schema.model.exception` (`manipulation-schema-model`); `SchemaRegistryValidateTest` failure-arms |
| FR-SR-04 | `SchemaRegistryClientFactory` provides the client as a named service: `url` (base path preserved, query/fragment/userinfo rejected), `basicAuthUserInfo`, `requestTimeout` (2s), `maxCacheEntries` (1024), `negativeCacheTtl` (30s); it enumerates `SchemaCompiler` plugins through the initialization context (de-duplicated by class), validates them as a configuration, logs the resolved map at startup; optional filter-wide `compilerDefaults` (`{plugin, config}` list, strictly bound at parse time): entries naming no loaded compiler or two entries resolving to the same compiler fail startup naming the entry and the loaded names; each bound wiring is initialised exactly once before first use (`initialize(config)` → opaque, value-equal wiring token → `create(token)`); the client holds the wirings read-only and exposes each bound configuration to steps (`SchemaRegistryClient.compilerWiring(String)`, keyed by every name the runtime reported for the bound compiler); unbound compilers run on built-in defaults, are never initialised, and are logged as `wiring: default`. The `SchemaRegistryValidate` step may bind its own per-step `compilerDefaults` block (a sibling of `service:`): a step entry replaces the filter-wide entry for the same compiler wholesale (unrestated fields take the built-in defaults — no field merging); unnamed compilers keep the filter-wide wiring; each step-bound wiring is initialised exactly once per step scope before first use; two scopes binding identical configurations produce equal wiring tokens. | `SchemaRegistryClientFactory`; `SchemaRegistryValidate.Config#compilerDefaults`; `SchemaRegistryClientFactoryTest`, `SchemaRegistryClientBindingTest`, `SchemaRegistryValidateCompilerDefaultsTest`, `SchemaRegistryValidateBindingTest` |
| UC-3 | Reject produced records that are not deframed / schema-conformant. | `SchemaRegistryValidateIT` (`manipulation-it`) |
| NFR-SEC-01 | Validation never triggers outbound requests beyond the configured registry host; registry auth is HTTP Basic; TLS trust from JVM properties. | `JsonSchemaCompiler` (disallow-remote loader, `manipulation-format-json-jackson2`); `SchemaRegistryClientFactory` javadoc |
| FR-PLG-05-adjacent | Tombstone (absent member) handling is per member; a record whose **value** is a tombstone can still fail on its **key**. | `SchemaRegistryValidate` javadoc; `SchemaRegistryValidateIT` (`keyAndValueAreValidatedIndependentlyThroughSeparateApplyToSteps`) |

Collaborates on: FR-SR-05/07 (`manipulation-framing-confluent`; the compiler plugin model and failure types live in `manipulation-schema-model`), FR-SR-06 (`manipulation-format-json-jackson2`), NFR-SAFE-01, FR-ERR-03/04.

## Threat model

**Trusted:** the Proxy User (registry URL, credentials, policies, classpath — plugins on it are trusted; the classpath-ownership accepted risk is stated under Architecture and decisions). **Untrusted:** the registry — its every response is hostile until parsed — and the records flowing through. **Untrusted:** the payload bytes.

| Threat | Mitigation |
|---|---|
| Hostile schema content (zero-byte-element Avro bombs, remote `$ref` hostile JSON Schemas) | Avro: declared-items bound (`avroMaxDecodedItems`, default 1 000 000, carried as `formatLimits["avro.maxDeclaredItems"]`; `0` disables) + Avro's own `org.apache.avro.limits.*` properties compose; JSON: compile with a loader that refuses all network access — remote `$ref` fails as a content failure, zero outbound requests |
| Registry outage degrades the produce path (every record blocked on HTTP) | Fetches never run on the assembly thread; per-id coalescing; failure is temporary → client retries; `respond` short-circuits with `UNKNOWN_SERVER_ERROR` naming no guilty record |
| Broken-but-immutable schema id hammered per record | 404 + whole-fetch content failures are poison/negative-cached for `negativeCacheTtl`, bounded by `maxCacheEntries`; a flavor that fails to compile is recorded on the positively cached entry and served from it (per (id, flavor), no TTL); transport never cached |
| Registry 4xx (auth misconfig) silently "temporary", causing retry storms | Non-404 4xx is **permanent** (`INVALID_RECORD`) — an auth misconfig fails closed and surfaces immediately instead of retrying forever |
| Non-conformant payload smuggled past the head | Payload must decode fully at the head (Avro pre-flight walk, trailing-garbage assertion) and the carried tree is validated as-it-is at this step — after edits included (Avro structural tree check / carried-tree JSON Schema validation); a member that is not one of ours re-decodes fully |
| Failure messages leak payload content (PII) into logs or `recordErrors` | Artifacts **synthesize** problem messages (a static description of the failing constraint); `recordErrors` carries the problem code (a token) and a bounded, escaped locator — never values; the RFC 6901 locator (property names, bounded 256, escaped) is the documented residual; schema text and payload bytes never reach a message |
| Credentials leaked via config | HTTP Basic, plaintext in the file — *no mitigation beyond file permissions*; documented loudly |
| Schema id not registered for the *expected subject* (id from a different topic) | **Not checked** — validation is by id only; subject-scoped validation is a documented limitation (would need a `/schemas/ids/{id}/versions` lookup per id or a topic-aware SPI; tracked, not implemented) |
| Header-carried schema id payloads | **Supported** through `Deframe` with `framing: header` — the member's bytes are exactly the payload; this step does not read headers. Magic-byte framing remains the default |
| `treeType` ambiguity silently resolved by classpath order | Fail closed: absent `treeType` with more than one loaded compiler for a raw type fails startup naming the candidates; a token reported by more than one loaded compiler fails configuration naming them (token uniqueness is also enforced at the service) |
| Registry serves payload that is valid bytes for the wrong id (id confusion) | Payload conformance is checked against **that id's** schema — no cross-id confusion possible; id space is the registry's |

**Not a boundary:** validation is by id — the plugin does not verify that the id belongs to the topic's declared
subject. Proxy Users needing that must validate at the client or wait for subject-scoped validation (issue tracker).
**Not a boundary:** a configuration with no `FailOnNull` gate passes tombstoned members silently — that is the
documented default (fail-closed is opt-in by composition, never a configuration key).

## Architecture and decisions

- **Payload scope, not record scope — the recast shipped.** Validation is an ordinary payload-scope stage inside `ApplyTo`: key and value are validated by separate blocks, ordering against other payload stages (redaction, decryption, masking) is the Proxy User's choice, and presence is the member's own case, not a configuration key. The record-scope `SchemaRegistryEnforce` was deleted, not recast.
- **One client per filter definition**, shared through the named service — one cache, one compile path, one set of failure types across every step.
- **Compilers are enumerated, never hard-coded.** The factory resolves the loaded `SchemaCompiler` plugins through the initialization context (the runtime's plugin registry — no `ServiceLoader` in the factory's code), de-duplicates by class, and hands the validated set to the client. An enumerated compiler with no bound configuration runs on its built-in defaults and is never initialized; unconfigured deployments pay nothing. The resolved map (raw type → token → class → code source) is logged at startup, so a Proxy User can see exactly which flavor of each format will compile registry schemas.
- **Compiler wirings bind at two scopes** (the `KmsService`/ADR 0021 pattern). Filter-wide `compilerDefaults` on the service's own configuration; a step-scope `compilerDefaults` block on this plugin's configuration, a sibling of `service:`. Both scopes share the same `{plugin, config}` shape, `@PluginImplName`/`@PluginImplConfig` binding (strictly, at parse time — an unknown implementation name, an unknown key or a missing `config` fails the configuration parse before anything runs) and the same two-phase wiring contract, via one shared code path (`CompilerWirings`): at scope configure time every entry is validated against the loaded compilers (an entry naming no loaded compiler — or more than one, when names are matched on classes — or two entries resolving to the same compiler, fails startup naming the entry and the loaded names) and initialised exactly once per scope, before first use — `initialize(config)` produces the opaque, value-equal wiring token, `create(token)` the compiling instance; the enumerated (factory) instance is never used for work. A step entry **replaces the filter-wide entry for the same compiler wholesale** — unrestated fields take the built-in defaults, never the filter-wide values (no field merging); unnamed compilers keep the filter-wide wiring; other compilers' filter-wide wirings are untouched. The step scope matches an entry on the loaded compilers' class hierarchies against the simple or the fully qualified name a Proxy User would write; both scopes initialise bound wirings through one shared code path (`CompilerWirings`). The client holds the filter-wide wirings read-only, keyed by every name the runtime reported for the bound compiler, and exposes them (`compilerWiring(String)`) — this plugin consumes the built-in Avro compiler's *effective* wiring (step binding if any, else filter-wide, else none) at its own configure time, translating `preFlightWalk` to `ParseOptions.formatLimits["avro.preFlightWalk"]` (`0` disables the walk; absent ⇒ on). Two scopes binding identical configurations produce equal wiring tokens (the enabler for deferred creation/memoisation — both deliberately not implemented). The tokens never leave the client. A lone third-party compiler replacing the shipped one for its flavor is covered by the classpath-ownership accepted risk.
- **Fail closed everywhere.** A member that was not deframed → permanent (naming the missing step); non-conformance → permanent (`SchemaConformanceException`, never typed as registry content, never cached); registry unreachable → temporary; wrong-type compiled artifact → permanent (`compiledAs` throws `RegistryContentException`); a parser throwing `RuntimeException`/`StackOverflowError` → permanent (static message); an empty member → permanent. The plugin never edits; on success the member is returned **reference-identical** (observe-only, zero-copy).
- **Avro decode bound composes with Avro's own limits.** `avroMaxDecodedItems` bounds array/map elements an Avro payload may declare on the byte path (default 1 000 000; `0` disables) — the walk itself allocates nothing; the bound is what stops a tiny payload declaring an unbounded number of zero-byte elements. It applies at the head (every member is decoded once, there) and on this step's fallback for a member that is not one of ours; a member carrying its tree is validated from the tree, where no declared repetition counts exist to bound. Avro's `org.apache.avro.limits.*` system properties apply in addition.
- **Validation is by id.** No subject resolution, no topic awareness, no header ids — documented limitations, not oversights.
- **Validation delegates to the artifacts the formats own** — the `AvroSchemaParser` artifact (in
  `manipulation-format-avro-generic`) validates the carried Avro tree structurally
  (`validate(Object, ParseOptions)`: fields by position, unions as the writer resolves them, enum symbols and
  fixed sizes checked) — decoding at the head happens exactly once; a member that is not one of ours
  (foreign tag or unsupported framing) falls back to a bounded re-decode of its unframed bytes; the JSON
  compiler's `JsonSchemaParser` artifact (in
  `manipulation-format-json-jackson2`) validates the carried tree without re-parsing it. Plugin failures carry
  no payload content (problem code + bounded, escaped locator only).
- **`treeType` pins one global flavor** — per record, the matching compiled artifact is used; a raw type with no such flavor fails the member permanently. Absent `treeType`, each raw type resolves to its only loaded compiler — anything else fails at startup naming the candidates.
- **Plugins on the classpath are trusted** — classpath ownership is the project's top-level accepted risk; it is not re-derived here. Untrusted-input handling (registry responses, schema text, payload bytes) is unchanged.
- **Scope widening accepted.** The validation stage can be placed anywhere in an `ApplyTo` pipeline, before or after other payload stages — order is the Proxy User's decision; a validation after a masking stage checks the masked bytes.

## Using it

Configure the service, then nest the plugin in an `ApplyTo` targeting `recordKey` and/or `recordValue` — see the
class javadoc for the exact YAML, and
[docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) (the SchemaRegistryValidate section: consumption of
the named service, presence semantics, failure semantics, the migration notes, the limitations above).
Behaviour of the failure split and the cache is documented in `manipulation-framing-confluent`'s README and javadoc.

## See also

- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — the Proxy User's reference
- `manipulation-framing-confluent` — the wire framing and the registry client/cache
- `manipulation-schema-model` — the registry model: ids, tree types, the compiler SPI, entries, failure types
- `manipulation-format-json-jackson2` / `manipulation-format-avro-generic` — the built-in compilers
- `manipulation-plugins` — the presence gates (`FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`) this plugin composes with
- `manipulation-spi` — the failure model
