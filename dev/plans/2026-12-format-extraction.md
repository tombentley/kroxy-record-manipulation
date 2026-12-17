# Plan — Format-module extraction and payload-scope schema validation

**Status:** proposed; nothing implemented. PR #15 merged 2026-12-16 (`cad74c5`); this plan executes against `main`. Reworked 2026-12-17 after a second design review (token-keyed compiler resolution; the artifact becomes an SPI `PayloadParser`; the record-scope enforcer is deleted), and reworked again 2026-12-17 to account for `2026-12-payload-member-presence.md` (which **lands before this plan**): `spi.payload.Result` is created there (sealed over `Value | Problems | Clear`), this plan's step 1 keeps only the parser vocabulary, the threat model is re-cast to the presence plan's plugin-trust policy (P5 — classpath plugins are trusted), and migration notes use `FailOnNull` gates instead of `onAbsentMember`. It builds on ADR 0014 (format-module naming and packaging, partially superseded here), ADR 0016 (framing-family modules, partially superseded here), ADR 0017 (client failures and caching) and ADR 0018 (schema-registry enforcer scope — **reopened and superseded here**), and is executed after the payload-member-presence plan (its step 5 rework, realised here). The Avro **codecs** (`RawAvroCodec`, `RegistryAvroCodec`, `ConfluentAvroCodec`) are split out into the companion plan `2026-12-avro-codecs.md`, which starts once step 5 here has landed. This plan creates `manipulation-format-avro-generic` with the compiler and its parser artifact only.

**Sequencing (updated):** this plan executes **after** `2026-12-payload-member-presence.md`. That plan creates the sealed SPI model assumed throughout here: `Payload` (`Null` | `Empty` | `Present`), `Result<T> permits Result.Value<T>, Result.Problems<T>, Result.Clear`, the gate plugins (`FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`) and the retirement of `onAbsentMember`. None of that is respecified here; this plan consumes it. Where the two plans' steps interact (step 1's SPI vocabulary; `docs/spi-compatibility.adoc`), the boundary is recorded in §5 and §8.

**Reworked again 2026-12-17 (third pass — compiler configuration):** `AvroSchemaCompiler` is no longer `@Plugin(configType = Void.class)` — it gains a typed **`AvroSchemaCompilerConfig`** (own record, not a `Map`), and the enumerated-plugin pattern from the **revised** `2026-12-service-factory-context.md` (PR #36, in this branch) is adopted: configuration is bound at the enumerating site through a StepConfig-shaped **`compilerDefaults` list** of `{plugin, config}` entries (open in the formats, bound strictly by the proxy parser), and compilers adopt the two-phase `initialize(Object)` / `create(CompilerInitialization)` contract — `CompilerInitialization` is an opaque, value-equal wiring token, which is what a later wiring memoisation can key on. Shape 2 is confirmed for the walk toggle (§4.5, §4.8): the cache artifact is wiring-neutral and shared per (id, flavor), and the scope-resolved knobs ride `ParseOptions.formatLimits` (`avro.preFlightWalk`, `0`/`1`), resolved per scope at configure time — the filter-wide block lives on the registry named service's config; the step's block, a sibling of `service:`, replaces filter-wide entries for the same compilers **wholesale** (never field-wise). `ParseOptions` is unchanged (`maxProblems` + `formatLimits` only); nothing becomes per-record.

**Reworked again 2026-12-17 (fourth pass — `compile()` failure contract):** `SchemaCompiler.compile(...)`'s failure contract allows it to throw whatever it needs; wrapping the failure as a `RegistryContentException` is the **caller's** job, not the compiler's — that is because not every use of a `SchemaCompiler` involves a schema coming from a registry. Every place the plan implied a compiler-side registry failure type is re-anchored (§1.2, §2, §3, §4.2, §4.4, §4.7, §6, §7, §8 item 45).

**Prerequisite:** #33 (planned in `2026-12-service-factory-context.md`), which gives `ServiceFactory.create` an initialisation context exposing the runtime's `pluginInstance` / `pluginImplementationNames` **and specifies the enumerated-plugin initialisation pattern** (bound `{plugin, config}` lists; the `initialize`/`create` two-phase contract; value-equal wiring tokens). Compiler discovery and wiring resolution use it (§3, §4.8); this plan does not duplicate the runtime's plugin loading.

**Scope constraints (owner decision, 2026-12-17).** An earlier revision of this plan declared `manipulation-records` / `manipulation-spi` off-limits. That constraint no longer holds: SPI changes in this plan are made by explicit owner decision, and are **additions only** — no deletions, no reinterpretation of existing types. `manipulation-records` is untouched. `docs/spi-compatibility.adoc` records the additions as pre-freeze additions (§6, step 7). The freeze still has not been designated; relocation remains free now and painful later.

**Why now:** `manipulation-framing-confluent` has exactly one consumer, the schema-registry validation plugin. Moving the format-specific parts out before #16 consumes them is the last cheap moment — and this plan now *performs* that recast instead of deferring it: validation ships as a payload-scope plugin, and the record-scope enforcer is deleted (§1.9, ADR 0018 reopened and superseded in step 8).

---

## 1. End-state shape

### 1.1 Modules and dependency direction

```
manipulation-spi (SPI-covered; freeze not designated)
        ▲
manipulation-schema-model        ← NEW, unfrozen, no Kroxylicious dependency
        ▲              ▲                         ▲
framing-confluent      format-json-jackson2      format-avro-generic ← NEW
                       (gains compiler + parser)
```

- `manipulation-spi` gains the payload validation vocabulary (§1.7): `spi.payload.PayloadParser`, `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`, and `spi.error.SchemaConformanceException`. `spi.payload.Result` (sealed over `Value`/`Problems`/`Clear`) and the sealed `Payload` cases are **created by the payload-member-presence plan**, not here. Additions only.
- `manipulation-schema-model` depends on `manipulation-spi` **only** (for exceptions). It knows nothing about framings, encodings, Jackson or Avro.
- Format and framing modules depend on `manipulation-schema-model`. Framing modules never depend on format modules. A format module may depend on a framing module only for (framing × encoding) codec shells (the codec plan), never the reverse.
- `manipulation-schema-registry` hosts the payload-scope validation plugin (§1.9); it no longer ships the record-scope enforcer.

### 1.2 New module: `manipulation-schema-model`

Unfrozen library, published with the project version, **not a plugin**. One purpose: *the schema model a registry serves, below any framing family and above any format.* Package `io.github.tombentley.kroxylicious.manipulation.schema.model`:

| Type | Kind | Notes |
|---|---|---|
| `SchemaId` | interface (open) | One registry-id namespace. `String describe()`; implementations are immutable records with value equality. §1.6. |
| `TreeType` | interface (open) | Identifies *the tree ecosystem* an artifact speaks — a proxy for "the top type of the format parsing library X", needed because Avro and Protobuf have no usable top type and Jackson 2/3 split their trees. Value equality is the contract; `String name()` is a stable lower-case config/log token (built-ins: `jackson2`, `jackson3`, `avro-generic`, `avro-specific`, `protobuf-dynamic`, `protobuf-compiled`). Implementations are immutable: singletons for scalar ecosystems (`Jackson2`, `Jackson3`, `AvroGeneric`, `ProtobufDynamic`), parametric records for schema-dependent ones (`AvroSpecific(String fingerprint)`, `ProtobufCompiled(String descriptorId)`; the latter two are not config-selectable). `describe()` for logs; never used for control flow. Third parties implement it in their own modules; equality holds only within a class. **Tokens must be unique among loaded compilers: two loaded compilers reporting the same `name()` fail configuration, naming both classes and their code sources (§3).** |
| `SchemaCompiler` | interface | A Kroxylicious plugin interface: implementations are `@Plugin(configType = …)` and registered in `META-INF/services` (§3). `String rawSchemaType()` (case-insensitive), `TreeType treeType()` — the ecosystem this compiler's artifacts speak — `Object compile(SchemaId key, String schemaText)` (key for attribution only) whose **failure contract is unrestricted** — it may throw whatever it needs; the re-anchored interface drops the en-passant `throws RegistryContentException` clause and declares no registry-specific failure type. Callers wrap (the registry client wraps whatever `compile` throws into `RegistryContentException` at the fetch seam, §4.2) — a schema need not come from a registry, so a registry failure type cannot be part of the compiler contract. `Set<String> formatLimitKeys()` (the `formatLimits` keys its artifacts honour; default empty). **Two-phase initialisation** (the enumerated-plugin pattern, `2026-12-service-factory-context.md`): `CompilerInitialization initialize(Object boundConfig)` — cheap, pure, no I/O, returns the value-equal wiring token for the bound config (or a shared token for config-less compilers) — and `SchemaCompiler create(CompilerInitialization initialization)` — returns the wired instance `compile` is called on (`this` for config-less compilers). The enumerated factory instance is never used for work. The javadoc states the **obligations** (§3) and the initialisation contract. |
| `CompilerInitialization` | marker interface | Opaque, immutable, **value-equal** wiring identity for a compiler plus its bound configuration. Produced by `initialize`, consumed by `create`; carries no behaviour. Value equality is the contract — it is what a later wiring memoisation keys on (not implemented; §7). |
| `SchemaEntry` | final class | Open container: `SchemaId schemaId()`, `String rawSchemaType()` (verbatim), a per-flavor map `TreeType → artifact` for every loaded compiler of the raw type (compiled at fetch time — §1.8). `compiledAs(Class<T>, TreeType)`. **Never returns null**: it throws `RegistryContentException` (permanent) for an absent flavor or a wrong artifact class, exactly as built today. |
| `SchemaCompilers` | class | Pure resolver over a **supplied** collection of compilers: builds the immutable `(rawSchemaType-ci, TreeType) → SchemaCompiler` map; a duplicate pair fails configuration, naming both classes **and their code sources**. It does no discovery of its own, so the module stays Kroxylicious-free. §3. |
| exceptions | moved | `schema.model.exception`: `RegistryContentException`, `RegistryUnavailableException`, `SchemaResolvingException`, `SchemaNotFoundException` (the last two now carry `SchemaId`). |
| *(absent)* | | `SchemaConformance` is **not introduced**. The artifact that would have implemented it is the `PayloadParser` (§1.7). There is one head operation in the payload pipeline and no separate "conformance" concept. |

Explicitly **not** here: wire framing, HTTP, caches, codecs, validation rule bodies, any Jackson/Avro/networknt reference, `TreeType` values referencing tree classes.

### 1.3 `manipulation-framing-confluent`, slimmed

Keeps:
- `ConfluentFraming`. `Frame` keeps `int schemaId`; wire fidelity is non-negotiable.
- The Confluent registry client and cache (entries carry per-flavor compile outcomes; §1.8).
- The Confluent `ContentId(int)` record.

Drops `org.apache.avro` and `com.networknt:json-schema-validator`. Keeps `jackson-databind` `provided`, because the client parses registry responses. The networknt exclusion travels to `manipulation-format-json-jackson2`. `SchemaRegistryClient` no longer loads compilers. Its constructor takes the resolved `SchemaCompilers`, built by the factory (§3), and it logs the resolved map at startup, per flavor.

### 1.4 `manipulation-format-json-jackson2`, extended

Gains `JsonSchemaCompiler` (moved; `@Plugin`, SL-registered, `treeType() = Jackson2`). Its artifact is a **`PayloadParser<JsonNode>`**: one object that owns both the parse and the schema check — there is no separate conformance class:

1. **Strict parse** through a `JsonFactory` pinned with fixed `StreamReadConstraints` (`maxNestingDepth`, `maxStringLength`, `maxNumberLength`, `maxNameLength`, `maxDocumentLength`; values chosen at implementation time, documented in javadoc and pinned by tests; Proxy User configurability is #20). Strict UTF-8 with a single tolerated leading BOM; `FAIL_ON_TRAILING_TOKENS`, `FAIL_ON_READING_DUP_TREE_KEY`, `USE_BIG_DECIMAL_FOR_FLOATS`; 2020-12 dialect default via `SpecVersionDetector.detectOptionalVersion(node, true)`; `DisallowSchemaLoader` — **shared with `JsonCodec`'s parse path**, one strict-mapper implementation per flavor module, so the codec and the parser can never drift.
2. **networknt validation** of the parsed tree against the compiled `JsonSchema`: `validate(JsonNode)` ⇒ `ValidationProblem(m.getCode(), rfc6901(m.getInstanceLocation()), m.getMessage())`, sort by `(locator, code)`, truncate to `options.maxProblems()`; `failFast(true)` when `maxProblems == 1` (the default); annotation collection off. A parse failure is itself a `ValidationProblem("parse", "/", rootMessage)`.

The artifact returns `Result.Value(node)` or `Result.Problems(≤ maxProblems, ≤ MAX_PROBLEMS, control-char-escaped)`. It never throws for a bad payload, and it never produces `Result.Clear` (§1.7); the call-site mapping (§4.4) still applies.

Also gains: nothing else. `JsonSchemaConformance` as a separate class does not exist. New code goes in the module root package; transformations stay in their own packages (ADR 0014). Do **not** redo the PR #15 rename (`7571916`).

### 1.5 `manipulation-format-avro-generic`, new (compiler and parser only)

- `AvroSchemaCompiler` (moved). `@Plugin(configType = AvroSchemaCompilerConfig.class)`, SL-registered, `treeType() = AvroGeneric`. `Schema.Parser` per call. Its artifact is a **`PayloadParser<Object>`** (top type `java.lang.Object`; the token, not the class, identifies the ecosystem) exposing the parsed `Schema` for the codec plan. `formatLimitKeys() = {"avro.maxDeclaredItems", "avro.preFlightWalk"}`. Adopts the two-phase initialisation (§1.2): `AvroSchemaCompilerConfig` (new top-level record in the module) — `@JsonProperty Boolean preFlightWalk`, nullable; absent ⇒ **on, unconditionally**; the only off switch, an OOM opt-out for trusted, profiled deployments, never a per-record knob and never field-merged across scopes (§4.8).
- The parser's `parse(buffer, options)` runs, in order: **(a)** the allocation-free `BinaryDecoder` walk from #15 — bounded by the item budget (`formatLimits["avro.maxDeclaredItems"]`, default 1,000,000, `0` disables) and `MAX_AVRO_DEPTH` (1024), discarding values, so it cannot allocate proportionally to attacker-declared repetition counts; **scope-configurable** (resolved at configure time per scope, §4.5/§4.8; carried as `formatLimits["avro.preFlightWalk"]`, `0` disables, absent ⇒ on — never per-record) and **on by default**; a payload leftover ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s) after the value")`; a decode failure ⇒ `ValidationProblem("decode", "/", rootMessage(e))`. **(b)** The materialising read into `GenericRecord`/datum tree, which can no longer declare repetition the walk didn't already bound; an `IOException | RuntimeException` there maps to the same `("decode", "/", …)` problem shape. From the outside the outcome is uniform: either `Problems` (a bounded list; the record is failed) or `Value(root)`. `Clear` is never produced (§1.7).
- The double-decode cost (two walks of every payload) is accepted and recorded as a deliberate limitation; a fused single-pass budgeted `DatumReader` is a filed follow-up.
- Locators stay `/` (a path-tracking locator remains a follow-up).
- `META-INF/services/…schema.model.SchemaCompiler` names `AvroSchemaCompiler`.

Dependencies: `manipulation-schema-model`, `manipulation-spi`, `org.apache.avro`. Package root `io.github.tombentley.kroxylicious.manipulation.format.avro.generic`.

### 1.6 The shared `SchemaId` design

```java
public interface SchemaId {
    /** Stable, printable description of the id's namespace and value — for logs and messages. */
    String describe();
    // Contract: immutable value types (records) with value equality that holds across JVMs.
}
```

| Family | Record | Width on wire |
|---|---|---|
| Confluent (and ccompat / native v3 defaults) | `ContentId(int value)` | 4 bytes |
| Apicurio ccompat, `globalId` mode | `GlobalId32(int value)` | 4 bytes |
| Apicurio v2 legacy (only if ever committed; ADR 0016) | `GlobalId64(long value)` | 8 bytes |
| AWS Glue | `GlueSchemaVersionId(UUID value)` | 16 bytes |

Decisions:

- **Equality semantics are the interface contract.** There is no boxing-widening and no `Long.valueOf` ritual.
- **Wire stays wire.** `Frame` keeps `int schemaId`. Id records are minted at the registry-fetch seam (cold path), never per record. Family caches key on the wire primitive internally; `SchemaEntry` carries the typed id.
- **Typed ids namespace the id *kind*, not the registry *instance*.** `ContentId(123)` ≠ `GlobalId32(123)`. Two Confluent-family registries in one JVM both mint `ContentId(7)` — `SchemaId` alone does **not** prevent that confusion; the codec plan handles cross-registry keying.
- **Config-time framing⇄registry check, later.** Filed as a follow-up, not built here.
- **Rejected:** (a) `String` keys; (b) generics (`SchemaEntry<K>`); (c) `long` (cannot hold a Glue UUID).

### 1.7 The SPI contract: one head operation, problems as data

The artifact that used to be "compiler product = conformance checker" **is** the parse operation. New types in `manipulation-spi` — **on top of** the payload-member-presence plan's SPI, which creates `spi.payload.Result` (sealed over `Value<T>(T root)`, `Problems(List<ValidationProblem>)` and `Clear`) and the sealed `Payload` cases. `Result` is **not** (re)created here:

```java
// spi.payload — Result itself is created by 2026-12-payload-member-presence.md;
// its parser-relevant contract is repeated here so this plan stands alone:
//   Result<T> permits Result.Value<T>, Result.Problems<T>, Result.Clear
//   Value<T>(T root)                    — null-rejecting compact constructor
//   Problems<T>(List<ValidationProblem>) — never empty; self-truncates to MAX_PROBLEMS
//   Clear                               — never produced by parsers; gate/ApplyTo currency

public interface PayloadParser<T> {
    /** Parses the buffer; never throws for a non-conforming payload. At most options.maxProblems()
     *  problems; a full list may mean more exist. Never returns Result.Clear. */
    Result<T> parse(ByteBuffer buffer, ParseOptions options);
}

public record ValidationProblem(String code, String locator, String message) { }

public record ParseOptions(int maxProblems, Map<String, Long> formatLimits) {
    /** Absolute ceiling on maxProblems. */
    public static final int MAX_PROBLEMS = 10;
    /** maxProblems = 1, no format-specific bounds. */
    public static final ParseOptions DEFAULT = new ParseOptions(1, Map.of());
}
```

```java
// spi.error
public final class SchemaConformanceException extends PermanentTransformException {
    // carries List<ValidationProblem> (capped copyOf) + a joined message; categorisation: permanent
}
```

Decisions:

- **`parse` is the method name** (validation is an expected, catered-for side-effect — not a separate concept). Validation *is* parsing; an operation either produces a tree or produces bounded problems. This is "parse, don't validate" applied to the pipeline head: every subsequent stage is the existing `PayloadTransform`.
- **One result vocabulary, sealed.** `Result<T>` is permitted only `Value`, `Problems` and `Clear` (the third case added by the presence plan). Third parties emit both parser outcomes; nobody extends the hierarchy, and parsers never produce `Clear`. The same vocabulary is shared by the compiled-schema artifacts and by the validation plugin; this is why the problem types live in the SPI rather than in `manipulation-schema-model` — they *are* payload-pipeline currency now. The `Result` records' own contract (`Value` null-rejection, `Problems` self-truncation to `MAX_PROBLEMS` and empty-rejection) is created and tested by the presence plan; this plan's acceptance tests exercise it from the parser side (§7).
- **`ValidationProblem` bounds itself.** The compact constructor rejects nulls. It truncates `code` to 64, `locator` to 256 and `message` to 512 characters (with a trailing `…`). It **escapes control characters** (CR/LF included) as `\uXXXX`. Locators and messages carry payload-derived content (property names, possibly personal data) into produce responses and logs; the bound and escaping hold regardless of which artifact produced the problem.
- **`maxProblems` defaults to 1** and is clamped to `1..MAX_PROBLEMS` at construction; the ceiling is absolute. `formatLimits` holds namespaced `long` keys, defensive-copied and unmodifiable; `0` disables a bound; negative values are rejected at construction (`IllegalArgumentException`).
- **Keys** are ignored by artifacts that don't own them; the fail-closed check sits at the **caller, at configure time** (§1.9), validated against the selected compilers' `formatLimitKeys()`.
- **Bounded, deterministic lists.** Implementations sort by `(locator, code)` and truncate to `maxProblems`. Callers still do `List.copyOf` and defensive truncation — the cap bounds what is retained, not peak allocation inside a validator (§1.4, §1.5).
- **`code`** is a token for logs and attribution; **never a metrics label**.
- **`locator`**: RFC 6901 Pointer (JSON) or `/` (Avro). Opaque to the engine.
- **Never throws** for non-conformance. Artifacts are classpath plugins and are trusted by policy (the presence plan's P5) — the plugin still maps `RuntimeException | StackOverflowError` from `parse()` to a permanent failure attributed to the step, as an engineering control with tests, exactly as the client does for compile (§4.4).
- **`SchemaConformanceException extends PermanentTransformException`**, sibling of `RegistryContentException` — deliberately not a registry content failure: the client's poison cache keys on that type, and a payload fault must never be typed as a registry fault. Exception-level attribution (which pipeline step) comes from the pipeline's step attribution; messages carry the joined problems.
- **Not surfaced:** networknt `OutputFormat`, debug/annotation output.

### 1.8 Fetch compiles all loaded flavors; the map is keyed `(rawType, TreeType)`

Compilation is a compile-at-fetch-time, cache-forever affair — it must never happen on a record thread. Fetch-time eager compilation is kept, with the key widened:

- At fetch, the client compiles the schema text **once per loaded compiler for the raw type** (usually exactly one — the single-flavor deployment pays exactly what it pays today). The entry carries the unmodifiable `TreeType → artifact` map.
- **Per-flavor compile outcomes live inside the entry**, not in a second cache key: a flavor whose compiler fails to compile is recorded as failed in the entry (with the failure — the failure the client observed, wrapped as `RegistryContentException` per §4.2). Consumers of that flavor get `RegistryContentException` naming the flavor at `compiledAs` — fail closed — while other flavors of the same id are served normally. The client caches the entry once, by id. Validation faults (`SchemaConformanceException`) are never typed as registry content failures, so no record-time outcome can poison a schema id at all.
- The validation plugin's `compiledAs(PayloadParser.class, token)` resolves its flavor's artifact from the map.
- Laziness was considered and rejected: compiling on first use would either happen on a record thread or force a second round-trip seam; for the deployments this project targets, eager per-flavor compile at fetch time is strictly simpler and costs one artifact per loaded flavor per id.

### 1.9 The record-scope enforcer is deleted; validation is a payload plugin

`SchemaRegistryEnforce` (record scope) is **deleted**, not recast in place and not kept for "later". Validation ships as a payload-scope plugin, `SchemaRegistryValidate`, configured in an `ApplyTo` step against the members to validate — key and value independently, in whatever pipeline the Proxy User assembles around it:

```yaml
services:
  - name: registry
    type: SchemaRegistryClientFactory
    config:
      url: https://kafka-schema-registry.example.com
      compilerDefaults:                # optional; filter-wide compiler wirings — open list of {plugin, config}
        - plugin: AvroSchemaCompiler   # any loaded SchemaCompiler plugin; bound by the proxy's config parser
          config:
            preFlightWalk: false       # optional; default true (OOM opt-out — trusted, profiled deployments only)
manipulations:
  - when: { direction: INTO_CLUSTER, inTopic: { withName: orders } }
    then:
      steps:
        - plugin: ApplyTo
          config:
            targets: [recordValue]
            steps:
              - plugin: SchemaRegistryValidate
                config:
                  service: registry            # required; SchemaRegistryClientFactory named service
                  avroMaxDecodedItems: 1000000 # optional; default 1000000; 0 disables (mapped to formatLimits)
                  treeType: avro-generic       # optional; see below
                  compilerDefaults:            # optional; REPLACES the filter-wide entries for the same plugins, wholesale
                    - plugin: AvroSchemaCompiler
                      config:
                        preFlightWalk: true    # unrestated compiler fields take built-in defaults, never filter-wide values
```

To fail tombstoned (absent) members — the policy `onAbsentMember: fail` expressed before the presence plan retired it — the Proxy User prepends the presence plan's gate, e.g. `Chain[FailOnNull, SchemaRegistryValidate, …]` (pseudo-notation; see the user guide migration table for the exact `Chain` config). The gate fails first, with its own attribution; validation never runs on a `Null` member when the gate is present.

- **Validation is observe-only.** The plugin strips the framing inline (magic byte + 4-byte id; a member that is not Confluent-framed fails permanently with a legible message, as today), parses only the post-frame bytes with the schema's `PayloadParser` for the configured flavor, and **returns the member payload reference-identical** on success — no copy, no re-encode, no write. On failure it throws `SchemaConformanceException` (permanent). There is no re-encode path and no `CodecTag` interaction.
- **Presence semantics (the presence plan's model, applied).** Every targeted member reaches the plugin, in all cases: absent members and tombstones are delivered as `Payload.Null`, zero-byte members as `Payload.Empty`. A `Null` member is returned **reference-identical** (`Result.Value(payload)`) without inspecting or framing it — a tombstone carries no bytes to violate a schema, and today's `skip` default is reached by composition, not by a bypass. An `Empty` member is *validated*: it exists, it carries zero bytes, and the strict parse of zero bytes fails, so it throws `SchemaConformanceException` (fail-closed for a present-but-empty member; decided in §8, item 34). The plugin never returns `Result.Clear`; it has no way to delete a member. (`Empty`-as-valid passthrough, if ever wanted, is the Proxy User's call via gate configuration, not this plugin's.)
- **`onAbsentMember` and `recordMembers` do not exist** — and have not for this plan to remove: the presence plan retires `onAbsentMember` outright (no deprecation window; unknown keys fail binding) and re-expresses absence policy as gate composition. Targeting is expressed by the `ApplyTo` block's `targets`, not the plugin. The fail-closed tombstone policy that `onAbsentMember: fail` provided is now `Chain[FailOnNull, SchemaRegistryValidate, …]`; `onAbsentMember: clear` (headers) becomes `Chain[RemoveMemberOnNull, …]`. **Migration hazard, restated:** the residual risk is a *valid* configuration that simply omits the gate — tombstoned members then pass validation silently, by design (presence plan: unconfigured default = pass-through). This is documented in #12 and the user guide (§6, §4.7 step 6), and `onAbsentMember` itself failing binding is the loud backstop for stale config files.
- **`treeType`** is optional. When absent, the plugin uses the only loaded compiler for the raw type; when more than one is loaded (Jackson 2 + Jackson 3 on one classpath — legitimate now), configure-time/startup failure **names the candidates**; the Proxy User names the flavor explicitly (`treeType:`) or removes one. When present, it is matched against the plugin's supported tokens by `name()`; an unknown name fails configuration, listing supported names, and an ambiguous name fails configuration naming the candidate classes (token uniqueness is enforced at resolution, §3). This is what "so long as we somehow know which to use" resolves to: the consumer declares its ecosystem, and ambiguity only ever fails loudly.
- **`avroMaxDecodedItems`** (when configured) becomes `formatLimits["avro.maxDeclaredItems"]`. If set explicitly and no loaded Avro compiler declares `avro.maxDeclaredItems`, configuration fails. A Proxy User bound can no longer silently no-op because the Avro module is missing or replaced (unchanged intent).
- **Compiler wirings are resolved per scope at configure time** (§4.8): built-in defaults < filter-wide (`compilerDefaults` on the registry named service's config) < the step's `compilerDefaults` block. Resolution is keyed by plugin implementation name; a narrower entry **replaces** the broader entry for that compiler as a whole — fields it does not restate take built-in defaults, never broader values (no field merging). Compilers not named in the narrower scope keep the broader wiring. Entries bind by the proxy's parser against the named compiler's `@Plugin(configType=…)`; an entry naming an unloaded compiler, a duplicate entry, or an unbindable config fails startup, naming the entry and the loaded names. The wiring resolved for a scope is what the parse call honours — the artifact stays wiring-neutral and shared per id (§4.8).
- **ParseOptions are built at configure time**, defensively truncated at the call site regardless.
- **Unknown raw types** remain a permanent failure naming the type, now via `compiledAs` throwing (§1.2).
- **Scope change, recorded:** any raw type whose compiled artifact is a `PayloadParser` the plugin can use is enforced, and enforcement is only as strict as that parser. Accepted — classpath plugins are trusted by policy (presence plan, P5); the Proxy User owns the classpath. Recorded in the plugin's documentation and in #12, stated as scope rather than re-derived as a threat row.
- **ADR 0018 is reopened** (owner decision, 2026-12-17): the recast is no longer benchmark-gated — the benchmark motivation dissolved once validation became a payload plugin on the unified `Payload`/`Result` semantics, and keeping a second record-scope path "until benchmarks" duplicates every rule exactly once per family. The gate is waived; a non-gating validation benchmark is filed as a follow-up. ADR 0018 is superseded in step 8, not by a separate plan.
- **Documented follow-up:** the plugin currently parses the member's post-frame `Present` bytes and never reuses a tree already carried by the payload (`PayloadContext` offers no peek-before-parse). Tree-reuse via a held flavor codec is a filed follow-up; when it lands, a `Chain` that already parsed (e.g. `JsonRemoveProperties` → `SchemaRegistryValidate`) pays one networknt walk instead of a decode. Header-target validation (`headersWithKey(<name>)` under the presence model; null-valued occurrences pass through per the plugin's `Null` rule) is likewise a follow-up — this plan validates `recordKey`/`recordValue` only.

### 1.10 `SchemaValidation` is deleted, not moved

As before: the Avro and JSON halves become the artifacts' `parse()` implementations. The joint façade has no remaining home; the wrong-kind `IllegalArgumentException` path dies (unknown raw type ⇒ `compiledAs` throwing; any other artifact class mismatch ⇒ same).

---

## 2. Moves

| From (`manipulation-framing-confluent`) | To | Notes |
|---|---|---|
| `registry/SchemaCompiler`, `registry/SchemaEntry` | `manipulation-schema-model` | `int schemaId` → `SchemaId`; `treeType()` added; javadoc re-anchored — `compile`'s failure contract is unrestricted (`throws RegistryContentException` dropped; callers wrap) |
| `registry/AvroSchemaCompiler` | `format-avro-generic` | artifact becomes `PayloadParser<Object>`; typed `AvroSchemaCompilerConfig`; two-phase initialisation; tests move |
| `registry/JsonSchemaCompiler` | `format-json-jackson2` | artifact becomes `PayloadParser<JsonNode>`; tests move |
| `registry/exception/*` | `manipulation-schema-model` (pkg `…schema.model.exception`) | unchanged semantics; ids become `SchemaId` |
| — (new) | `schema.model.CompilerInitialization` (value-equal wiring tokens); `format-avro-generic.AvroSchemaCompilerConfig` (typed record) | step 2/5; the enumerated-plugin pattern per the revised #33 plan |
| — (new) | `spi.payload.PayloadParser`, `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`; `spi.error.SchemaConformanceException` | step 1. `spi.payload.Result` (sealed: `Value` / `Problems` / `Clear`) and the sealed `Payload` cases are created by the payload-member-presence plan, not here |
| `validate/SchemaValidation` | **deleted** | walk + `ItemBudget` + `MAX_AVRO_DEPTH` + `DEFAULT_MAX_AVRO_ITEMS` move with the Avro half |
| `SchemaRegistryEnforce` (manipulation-schema-registry) | **deleted** | replaced by `SchemaRegistryValidate` (§1.9) |
| `framing/ConfluentFraming` | stays | `ContentId` minted at the fetch seam |
| main SL file (built-ins) | split | re-created per format module; the framing module ships none |
| test SL file (`BombCompiler`) | dropped | resolution tests pass compilers explicitly to `SchemaCompilers`; factory tests use a fake initialisation context |
| `package-info.java` files | move with their packages | re-anchored |
| plugin README / FR rows / docs (enforcer) | rewritten | FR-SR-01 reworded to payload-plugin enforcement; migration notes (gates, not `onAbsentMember`) in #12 and user guide |

---

## 3. Compiler discovery, through the runtime's plugin registry

Discovery is the Kroxylicious runtime's job, and this plan does not duplicate it: there is no private `ServiceLoader` anywhere.

- Format modules ship `@Plugin(configType = <their typed config>.class)` compilers listed in `META-INF/services/…schema.model.SchemaCompiler`. The runtime discovers them exactly like any other plugin: its class loader, its once-per-interface load, its ambiguous-name handling. The annotation's config type is real now — but no config is ever bound at the enumerated site; see below.
- **`SchemaRegistryClientFactory.create(config, context)`** (#33) enumerates `context.pluginImplementationNames(SchemaCompiler.class)` and instantiates each through `context.pluginInstance(...)`. It de-duplicates by `Class`, because the runtime reports both the simple and the fully qualified name of each class.
- **Configuration reaches an enumerated compiler only through an enumerating site's bound block** — the KmsService pattern (revised #33 plan). The registry service config carries the filter-wide `compilerDefaults` list and the validation step config the per-pipeline one (`{plugin, config}` entries; bound by the proxy's parser against the named compiler's `@Plugin(configType=…)`, strictly, at parse time). The enumerator validates that every bound entry names a loaded compiler (unknown name fails startup naming the entry and the loaded ones), rejects duplicate entries, and then, per wiring, calls `initialize` then `create` exactly once, before first use, on the configuration/startup thread. An enumerated compiler with no bound entry is used as-is on its built-in defaults and its initialisation phase is not called — unconfigured deployments pay nothing.
- **Wirings are resolved per scope and are value-equal** (§4.8): the service resolves the filter-wide wirings at creation and holds them read-only; the step resolves its own on top, replacing same-named filter-wide entries **wholesale**. The artifact the client fetches is wiring-neutral and shared per id; scope knobs ride `ParseOptions.formatLimits`.
- **Startup log** of the resolved map: raw type → token → class → code source (jar), plus each compiler wiring resolved per scope (or `default`).
- It hands the compilers to `SchemaCompilers` (§1.2), which builds the immutable case-insensitive `(rawSchemaType, TreeType) → SchemaCompiler` map. **A duplicate (raw type, token) pair fails configuration**, naming both classes **and their code sources**. Two compilers that claim the *same* capability fail; two that claim different ecosystems (Jackson 2 and Jackson 3 for `JSON`) co-exist. This replaces both behaviours: today's "built-ins always win", and the intermediate plan's single-compiler-per-raw-type rule.
- **Token uniqueness is enforced separately from capability uniqueness.** `name()` is matched by string in configs and logs, and `TreeType` equality holds only within a class, so two third-party ecosystems could both claim the same token (say `avro-generic`) without tripping the `(rawSchemaType, TreeType)` duplicate rule — leaving a `treeType:` config with two string-equal candidates. The resolver therefore also fails configuration when two loaded compilers report the same token name, naming both classes and their code sources, exactly as for duplicate capabilities. A `treeType:` config naming a shared token fails configuration listing the candidate classes. (Related: #34, canonical cross-registry format naming.)
- No compiler for a raw type ⇒ `SchemaEntry` carries an empty flavor map ⇒ `compiledAs` throws `RegistryContentException`; the payload plugin fails that member permanently, naming the raw type (§1.9).
- **Obligations in the `SchemaCompiler` / `PayloadParser` javadoc:** no I/O and no external resolution (NFR-SEC-01), bounded compile, bounded result, thread-safe. The obligations split by side of the seam: **`compile`'s failure contract is unrestricted** — it may throw whatever it needs, and the interface declares no registry-specific failure type, because a schema need not come from a registry; the registry client wraps whatever it throws into `RegistryContentException` at the fetch seam (§4.2). **`parse` never throws for non-conformance** (§1.7); it still maps `RuntimeException | StackOverflowError` at the call site as an engineering control (§4.4). **Plus the initialisation contract:** `initialize` is cheap, pure and validating (fail startup on bad config), returns a value-equal token, has no I/O and no side effects; `create` returns the compiling instance and is never called with a token this plugin did not produce.
- **Accepted risk (root accepted risk, not a per-module row):** a lone third-party compiler for a (raw type, token) pair, installed without the shipped module, replaces the shipped behaviour for that flavor. It might, for example, resolve remote `$ref`s, or ignore `avro.maxDeclaredItems`. Under the presence plan's plugin-trust policy (P5) classpath plugins are trusted and unsandboxed; classpath ownership is the project's top-level accepted risk, stated once in the root docs and each module's Architecture and decisions — never re-derived as a per-module threat row. The startup log (transparency), the duplicate-capability failure and the token-uniqueness failure (§3) remain as the loud, configuration-time checks. The previous "built-ins always win" guarantee does not return; the READMEs state this, they do not restate the old guarantee.
- Shading: add "never shade `META-INF/services/…SchemaCompiler`" to #24.

---

## 4. Notes and sharp edges

### 4.1 Artifact = compiler product = the head parser
One object with two typed views: `compiledAs(PayloadParser.class, token)` at call sites, and the concrete type (`AvroSchemaConformance`-shaped parser) where the codec plan needs the raw `Schema`.

### 4.2 Failure mapping (revised)
Transport ⇒ `RegistryUnavailableException` (temporary). Content/compile ⇒ `RegistryContentException` (permanent, poison-cached **per (id, flavor)**, §1.8) — and "compile" here means: **the client wraps whatever `compile` throws**, regardless of type (a compiler-invented exception type included), because `compile`'s failure contract is unrestricted and a schema need not come from a registry; compilers are not required to know or produce registry failure types. Non-conformance ⇒ `Result.Problems` data, then `SchemaConformanceException` at the plugin (permanent, never cached). Resolution ambiguity ⇒ configure/startup failure, never a record-time path.

### 4.3 networknt mapping
As §1.4. `maxEvaluationSteps`/`maxEvaluationDepth` exist only in networknt 3.x (Jackson 3 build), unavailable here.

### 4.4 Artifacts are trusted classpath plugins
The plugin maps `RuntimeException | StackOverflowError` from `parse()` to a permanent failure attributed to the step — an engineering control with tests (a misbehaving pipeline can block its own records; bugs are not adversaries), not a threat-table entry. The discriminating-power property is unchanged: a throwing artifact can block its own flavor, not the pipeline. The same shape guards the fetch seam: the registry client maps `RuntimeException | StackOverflowError` from `compile()` to `RegistryContentException` (permanent, poison-cached per (id, flavor)) regardless of the failure type the compiler chose (§4.2) — the compile-side counterpart of the same engineering control, not a compiler obligation.

### 4.5 Avro parser: two passes, scope-configurable
The allocation-free walk exists so nothing downstream can allocate proportionally to attacker-declared counts. With the unified SPI there is no validate-only caller any more, but removing the walk would leave the materialising read unbounded; fusing the budget into a custom `DatumReader` is the follow-up that would pay for one pass. Until then, **both passes run by default** and the walk's toggle is resolved **per scope at configure time** (§4.8) — the filter-wide `compilerDefaults` entry on the registry named service's config, replaceable **wholesale per compiler** by the step's `compilerDefaults` block — and carried as `formatLimits["avro.preFlightWalk"]` (`0` disables, absent ⇒ on), never as per-record options. "Configurable" never means "optionally bounded": with the walk off, the reader's own errors become `decode` problems, but the budget guarantee is silently lost, so the default is unconditionally on and the toggle exists for trusted, profiled deployments only. Documented in the artifact javadoc and the module README.

### 4.6 Why the record-scope enforcer dies instead of lingering
Two validation paths means every bound, locator, escape and failure mapping gets implemented (and drifts) twice. The unified path also reclaims ADR 0018's premise: there is nothing to benchmark against once validation is the ordinary payload stage — the Compare-and-keep behaviour is exactly `Chain` with other payload steps. The enforcer's deletion, the plugin's introduction, the config migration and the threat-model scope-widening all land in one step (step 6), so no intermediate release carries both.

### 4.7 README, threat-model and requirement updates per step (AGENTS.md)

**Plugin-trust policy (presence plan, P5 — applies to every README this plan touches).** Classpath plugins — first-party and third-party compilers, tree types, artifacts, and the validation plugin itself — are **trusted**; classpath ownership is the project's top-level accepted risk, stated once in the root docs and in each affected module's *Architecture and decisions*, never re-derived per module. Per-module threat tables carry **untrusted-input rows only** (the registry, its responses and schema text, and the payload bytes) plus the module's own containment results. Engineering controls with tests (the §4.4 call-site mapping; the sibling `SchemaConformanceException` type; the startup log; the duplicate-capability and token-uniqueness failures) are recorded under Architecture and decisions, not as threat rows. New and rewritten READMEs are born compliant with the `AGENTS.md` skeleton trust wording as changed by the presence plan (trusted / untrusted; no semi-trusted tier anywhere).

- **Step 1:** `manipulation-spi/README.md` — extend FR-SPI-02/FR-SPI-05 evidence with the new types (no new requirement IDs; they'd cover behaviour this document does not own). The presence plan's step 1 owns the sealed `Payload` cases and the `Result` vocabulary and reworks the SPI threat table for presence; this plan extends the evidence with the parser vocabulary. `manipulation-spi` threat model: `Result`/`Problems` untrusted-content bounds noted (shared with the presence plan); `SchemaConformanceException` messages carry **at most `MAX_PROBLEMS` bounded, control-escaped but unredacted payload-derived problem fragments** (property names, possibly personal data) into logs and `recordErrors` — bounded and escaped, not redacted; accepted and documented as such (an untrusted-data handling row, kept). `package-info.java` records that locators are opaque to the engine (RFC 6901 or `/`), never parsed and never used for control flow.
- **Step 2:** new `manipulation-schema-model/README.md`. Also: the `AGENTS.md` module list and the root README table. Threat model must cover (trusted: the Proxy User and classpath plugins — compilers, tree types, artifacts; untrusted: the registry, its responses and schema text):
  - **Compile-time resource exhaustion from hostile registry content** (untrusted input: exponential combinator blowup, recursive `$ref`, gigantic compiled artifact retained for the cache lifetime); amplified per loaded flavor (compile runs once per flavor per id) — **no mitigation** beyond executor isolation (never the assembly thread, NFR-PERF-02) and per-(id, flavor) cache isolation; accepted, startup-logged. (Also verify while open: any bound on registry response size before the client's Jackson parse.)
  - Architecture and decisions, not threat rows (per the policy above): the compiler obligations (no I/O, bounded compile, bounded result, thread-safe; `compile`'s failure type unrestricted — the caller wraps, `parse` never throws for non-conformance) are contract, not enforcement — they hold for a hostile *registry* only to the extent the shipped compiler enforces them, which is why the compile-exhaustion row above stands. The startup log (raw type → token → class → code source) is transparency. The duplicate-capability and token-uniqueness failures (§3) are loud configuration-time checks. A conformance fault typed as a content failure would poison a *valid* id/flavor (`RegistryContentException` poison-caches; one non-conformant record would then deny service to every valid record for that id for `negativeCacheTtl`) — this is why `SchemaConformanceException` is a sibling of the registry content exceptions and is never poison-cached: an engineering control, acceptance-tested; the poison row covers only per-(id, flavor) compile faults. Token collision is a configuration-time loud failure (§3), not an adversarial row. A lone third-party compiler replaces the shipped behaviour for its flavor — the root accepted risk (classpath ownership), startup-logged; the previous "built-ins always win" guarantee explicitly does not return, and the README says so.
  - **Peak allocation inside validators before truncation** — `MAX_PROBLEMS=10` bounds what is retained, not what networknt/Avro allocate transiently (networknt 2.x has no `maxEvaluationSteps`; the Avro materialising read is bounded only because the walk runs first) — **no mitigation** in the Jackson 2 build; fail-fast default (`maxProblems = 1`); residual accepted by the Proxy User.
  - **Cross-registry id confusion**: two Confluent-family registries both mint `ContentId(7)` — `SchemaId` namespaces the id *kind*, not the registry *instance* — **no mitigation here**; cross-registry keying is the codec plan's (#34 rebased).
- **Step 3:** `manipulation-framing-confluent/README.md` rewritten to the slimmed scope; the already-false "Avro: per-call `GenericDatumReader`" row corrected (one-line fix PR ahead of this plan if it lands first); FR-SR-07 becomes "schema types plug in as `SchemaCompiler` plugins keyed by (raw type, tree type), discovered by the proxy runtime; duplicates of identical capability fail startup; enumerated compilers initialise through the factory/create pattern against config bound at the enumerating site". The factory also resolves the filter-wide `compilerDefaults` wirings at creation (unknown/duplicate/unbindable entries fail startup naming the entry and the loaded names) and holds them read-only for steps; the startup log covers the wirings. The threat-table row that read "built-ins win their raw type" is **deleted, not reworded** (policy: a lone third-party compiler is the root accepted risk — plugins are trusted; the Architecture and decisions section states classpath ownership once, the startup log is transparency, and the duplicate-capability and token-uniqueness failures are the loud configuration-time checks — the README must not tabulate compiler trust as a threat). The poison-cache row becomes per-(id, flavor) (improved blast radius — a flavor-scoped content failure no longer denies service to other flavors of the same id); the "Registry lies about the raw type" row keeps the case-insensitive raw-type matching but drops the built-ins-win clause; compile-at-fetch now runs **once per loaded flavor per id** (CPU amplification bounded by the flavor count; hostile-schema compile exhaustion — see step 2 — has **no mitigation**). NFR-SEC-01 evidence moves to format modules.
- **Step 4:** `manipulation-format-json-jackson2/README.md`. Registry-served schemas become a new **untrusted** input, run inline on the calling thread when cached. New threat rows: regex backtracking via `pattern`/`patternProperties`: **no mitigation** yet (#35); combinator and recursive-`$ref` CPU: **no mitigation**; `uniqueItems`: hash-based, accepted; peak validator memory: `StreamReadConstraints` + fail-fast; residual accepted by the Proxy User; peak problem-list allocation before sort-then-truncate (networknt 2.x has no `maxEvaluationSteps`): **no mitigation**; fail-fast default bounds it at `maxProblems = 1`; residual accepted by the Proxy User; payload content in locators/messages: escaped and bounded (not redacted — see step 1); `StreamReadConstraints` pinned with no Proxy User knob until #20.
- **Step 5:** new `manipulation-format-avro-generic/README.md`; `AGENTS.md` list. The README lists "pre-flight walk, item budget, two-pass cost, the walk-off toggle, locators `/`, trailing-garbage rejection, deep-nesting mapping" as *architecture and decisions* (the walk-off toggle is an operator opt-out recorded there as an OOM opt-out with the default unconditionally on, never a per-record option; resolved per scope at configure time (§4.5, §4.8 — filter-wide on the registry service config, replaceable wholesale per compiler on the step's `compilerDefaults`); `avro.maxDeclaredItems: 0` is an explicit Proxy User choice checked at configure time against loaded compilers, §1.9; `StackOverflowError` mapping is the §4.4 engineering control; two-pass cost is the accepted CPU trade with the fused-`DatumReader` follow-up; locators stay `/` with the path-tracking follow-up obliged to redo the payload-content analysis). The threat model carries untrusted-input rows only (trusted: the Proxy User and classpath plugins; untrusted: registry responses, schema text and the payload bytes):
  - **Attacker-declared repetition counts vs heap** — mitigation: allocation-free `BinaryDecoder` walk bounded by `avro.maxDeclaredItems` (default 1 000 000; `0` disables) and `MAX_AVRO_DEPTH` (1024) runs *before* any materialising allocation; walk discards values, allocates nothing proportional to declared counts.
  - **Hostile compiled schema, compile-time cost** (deep nesting, huge unions/branches) — untrusted registry schema text; **no mitigation**; executor isolation only (see step 2).
  - **Trailing garbage / non-exhaustive decode** — rejected (`trailing-garbage` problem); partial conformance never passes (untrusted payload bytes).
- **Step 6:** `manipulation-schema-registry/README.md` rewritten for the payload plugin: presence semantics (the plugin passes `Null` members through reference-identical; `Empty` members are validated and fail; `Clear` is never produced — §1.9), `formatLimits` plumbing and its configure-time key check, `compilerDefaults` resolution per scope (filter-wide on the registry service; per-step sibling of `service:`; same-named entries replace filter-wide wholesale; unknown/duplicate/unbindable entries fail startup), `SchemaConformanceException`, FR-SR-01 reworded to "conforms per the raw type's compiled `PayloadParser`". Threat model keeps untrusted-input/data rows only: the failure path carries the bounded, control-escaped, unredacted payload-derived problem list into logs and `recordErrors` (see step 1) — documented, not redacted; the validation plugin returns input reference-identical on success (no copy, no re-encode) is recorded as architecture, as is **scope widening** (enforcement is only as strict as the installed parser — accepted, stated as scope in §1.9 and #12, not re-derived as a threat row), **`treeType` ambiguity** failing configuration naming the candidate classes (§3), and **`SchemaConformanceException` never typed as `RegistryContentException`** so one non-conformant record cannot poison a valid id/flavor — an engineering control, acceptance-tested, the poison row covers compile faults only. **Migration hazard, restated:** the residual risk is a *valid* configuration omitting the `FailOnNull` gate, leaving tombstoned members passing validation by design — flagged in #12 and the user guide; stale `onAbsentMember` keys fail binding since the presence plan, which is the loud backstop. User guide + example rewritten (`ApplyTo` block, migration snippet calling out the gate form and the pass-through default). Old enforcer tests adapted, not copied.
- **Step 7:** parent POM `modules`/`dependencyManagement`/properties; `docs/` module lists (`_modules/proc-installing.adoc`, `_modules/proc-codec-using-plugin.adoc`, `plugin-developer-guide.adoc` — new "registry-compiled parsers" section); `docs/spi-compatibility.adoc` (the presence plan's and this plan's SPI additions recorded together as pre-freeze additions — one section, not two parallel ones).

### 4.8 Compiler configuration: scopes, wirings and whole-config replacement
**Prior art.** `RecordEncryption` binds its KMS through its own YAML block (`kms:` + `kmsConfig:`), resolved at the enumerating site and initialised before use (`kmsPlugin.initialize(...)`; `buildKms()`). Enumerated plugins never bind their own config and never see it at a "declaration site" of their own — there is none. Compilers are the same shape, with two phases so the wiring is a value, not a mutated singleton.

**Scope hierarchy (narrower wins, wholesale):** built-in defaults < filter-wide (`compilerDefaults` on the registry named service's config) < the step's `compilerDefaults` block (sibling of `service:` on `SchemaRegistryValidate`). Resolution is keyed by plugin implementation name; a narrower entry **replaces** the broader entry for that compiler as a unit — fields it does not restate take built-in defaults, never broader values (no field merging; configs need not be flat scalar maps). Compilers not named in the narrower scope keep the broader wiring. Verbose restatement is the accepted cost; unconfigured deployments pay nothing (the enumerated provider instance is used as-is and its initialisation phase is not called). `ApplyTo`'s contract is unchanged — the override lives on the consuming step.

**Two-phase initialisation.** Each compiler gains `initialize(Object boundConfig): CompilerInitialization` and `create(CompilerInitialization): SchemaCompiler` (§1.2). Phase 1 is cheap, pure and validating — it fails startup on bad config before any wiring exists. Phase 2 returns the compiling instance; its cost may be paid at scope configure time (deferred creation) rather than filter init. `CompilerInitialization` is opaque and **value-equal**: two scopes binding the same config produce equal tokens, which is the contract that makes a later wiring memoisation (identical overrides across pipelines ⇒ one wired instance) safe to add without SPI changes. Neither deferral nor memoisation is implemented now (§7).

**Shape 2 for the bounds.** The compiled artifact is wiring-neutral and **shared** per (id, flavor) — fetch compiles once per loaded flavor (§1.8) and the walk toggle is not baked into it. The scope-resolved knobs ride the parse call: the step translates its resolved wiring to namespaced `formatLimits` at configure time (`avro.preFlightWalk`, `0`/`1`; `avro.maxDeclaredItems` unchanged); the artifact honours them per call. `ParseOptions` is unchanged — `maxProblems` and namespaced `long` keys, `0` disables, exactly as §1.7. No configuration reaches `parse()` except through that channel. `formatLimits["avro.preFlightWalk"]` is absent ⇒ on.

**Service-to-step channel.** The registry service resolves the filter-wide wirings at `create`, holds them read-only, and exposes them to steps (e.g. `SchemaRegistryClient.compilerWiring(String pluginName)` returning the token); the step resolves its own block on top of that — a same-named entry replaces the service's for that compiler wholesale. No new member on `PayloadInitializationContext`; no `ApplyTo` change.

**Explicitly rejected:** binding at the enumerated site in the registry (no such step exists); a mutating `config(C)` on the enumerated provider singleton (last-write-wins across scopes); an untyped `Map<String,Object>` block bound by hand in plugin code (duplicates the proxy's strictness; the list binds natively and fails at parse time); a closed record of known compilers (`avro:`, `json:` members — not open in the formats); field-level merging across scopes; per-record knobs for compiler bounds.

---

## 5. Sequencing

**This plan executes after `2026-12-payload-member-presence.md` (that plan's step 5 outcome is the rework realised here).** Each step must be green. Steps 1→2 are ordered; steps 4 and 5 are independent of each other; step 6 needs 4 and 5; step 7 needs 6; step 8 needs everything.

1. `feat(spi): payload validation vocabulary — PayloadParser, ValidationProblem, ParseOptions, SchemaConformanceException`. Additions only to `manipulation-spi`, **on top of** the presence plan's step 1 (sealed `Payload`; `Result` over `Value` / `Problems` / `Clear`; presence-aware `PayloadTransform`; gates; `onAbsentMember` retired). Owns: `ValidationProblem` bounds/escaping, `ParseOptions` clamp/rejection, `PayloadParser`, `SchemaConformanceException`; the `Result` records' own contract (null-rejecting `Value`, `Problems` self-truncation and empty-rejection) is created by the presence plan and exercised here from the parser side. package-info and READMEs updated in the same change.
2. `feat(schema-model): introduce `manipulation-schema-model``. `SchemaId`, `TreeType` (+ built-in values), `SchemaEntry` (flavor map; `compiledAs(Class, TreeType)`), `SchemaCompilers` (code-source diagnostics), exceptions, and tests.
3. `refactor(framing-confluent)!: move registry model to manipulation-schema-model`. Relocations, `ContentId` at the seam, client takes `SchemaCompilers`, per-flavor eager compile at fetch, per-(id, flavor) negative cache; `SchemaRegistryClientFactory` discovers compilers through the #33 context, resolves the filter-wide `compilerDefaults` wirings at creation (unknown entry fails startup naming the entry and the loaded names), holds them read-only for steps, and logs the map and the wirings; drop avro/networknt. Requires the revised #33 plan. The `!` is because `SchemaEntry`'s key/lookup changes and `SchemaCompilers` is not binary-compatible with its previous (never-released) shape.
4. `feat(format-json-jackson2): JSON schema compiler + PayloadParser artifact`, including `StreamReadConstraints`, fail-fast, shared strict mapper with the codec.
5. `feat(format-avro-generic): new module with compiler + PayloadParser artifact` (pre-flight walk; item budget; `MAX_AVRO_DEPTH`; trailing-garbage rule; typed `AvroSchemaCompilerConfig` with the two-phase `initialize`/`create` contract in the wiring). This unblocks `2026-12-avro-codecs.md`.
6. `feat(schema-registry-validate): payload-scope validation plugin replaces the record-scope enforcer`. Covers configure-time `ParseOptions` + key check, framing read inline, `SchemaConformanceException` mapping, reference-identical pass (including the `Null` pass-through), `Empty`-members-fail semantics, `treeType` selection and ambiguity failure, **`compilerDefaults` resolution per scope — filter-wide on the registry service's config, per-step (sibling of `service:`) replacing same-named filter-wide entries wholesale; translation to `formatLimits` at configure time; unknown/duplicate/unbindable entries fail startup —** and the deletion of `SchemaRegistryEnforce`. FR-SR README rework + threat model; user-guide migration snippet (gates, not `onAbsentMember` — the loud backstop is binding failure on the retired keys; the behavioural note is the pass-through default for tombstones).
7. `chore(docs)`: module lists, compatibility notes (SPI additions), #12 addenda (§6).
8. Final PR: a new ADR (**"Payload-scope schema validation supersedes …"**) covering: validation as a payload pipeline stage; the unified `PayloadParser`/`Result` contract in the SPI (as shaped by the payload-member-presence plan, whose ADR already covers the sealed cases and `Result.Clear`); token-keyed `(rawType, TreeType)` compiler resolution (duplicates = identical capability); the deletion of the record-scope enforcer. Adds `Status: Superseded by` to ADR 0018 (§1.9), ADR 0014 (in part: flavour coexistence per token) and ADR 0016 (in part: duplicates, format-before-consumer). Adds the ADR index line; deletes this plan.
9. File follow-ups: the framing⇄registry config-time check; the Avro path-tracking locator; the fused single-pass budgeted `DatumReader`; tree-reuse in the validation plugin via a held codec; validation benchmark as a non-gating follow-up; metrics codes (feeds #21); canonical cross-registry format naming (rebase of #34); validation of header occurrences (`headersWithKey` under the presence model; null-valued occurrences pass through per the plugin's `Null` rule). Already filed: #33, #34 (rebased), #35.

---

## 6. Release-notes (#12) addenda

- New unfrozen modules `manipulation-schema-model` and `manipulation-format-avro-generic`.
- **SPI additions (manipulation-spi):** `spi.payload.PayloadParser`, `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`; **new SPI exception** `spi.error.SchemaConformanceException` (permanent). No existing type changed. The SPI breaking changes — sealed `Payload` (`Null`/`Empty`/`Present`), `PayloadTransform` returning `CompletionStage<Result<Payload>>`, `Result.Clear`, the presence-aware pipeline and the `onAbsentMember` retirement — are recorded in the payload-member-presence plan's release-notes addenda, not repeated here; both plans' additions are recorded together in `docs/spi-compatibility.adoc` as pre-freeze additions (§5, step 7).
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException` and `SchemaCompiler` carry `SchemaId` and `TreeType`. `SchemaCompiler` gains the two-phase `initialize(Object)` / `create(CompilerInitialization)` initialisation contract, and schema-model gains `CompilerInitialization` (opaque, value-equal wiring identity) — a lone-compiler classpath is otherwise unaffected (no config bound ⇒ the enumerated instance is used as-is). `SchemaCompiler.compile` no longer declares `throws RegistryContentException`: the failure contract is unrestricted — compilers may throw whatever they need, and wrapping as `RegistryContentException` is the caller's job (the registry client wraps any compile failure at the fetch seam, poison-cached per (id, flavor)), because not every use of a `SchemaCompiler` involves a registry-fetched schema. Third-party compiler implementations whose `compile` throws `RegistryContentException` today may keep doing so — the contract simply no longer requires it.
- **Breaking (plugin replacement):** `SchemaRegistryEnforce` (record scope) is **removed**. Validation is `SchemaRegistryValidate` (payload scope), configured inside an `ApplyTo` step targeting `recordKey` and/or `recordValue` (header targets are a follow-up). `recordMembers` does not exist; `onAbsentMember` does not exist either — it was retired by the payload-member-presence plan (unknown keys fail binding, loudly). Targeting lives in `ApplyTo`; absent members transit the pipeline as `Payload.Null` and reach all stages. **Presence semantics:** the plugin returns a `Null` member reference-identical (tombstones pass validation by default — today's `skip` default, reached by composition); a zero-byte (`Empty`) member is validated and fails with `SchemaConformanceException`; the plugin never returns `Result.Clear`. `avroMaxDecodedItems` unchanged in meaning and default. Migration example in the user guide. **Migration hazard, called out explicitly:** the residual risk is a *valid* configuration with no `FailOnNull` gate — tombstoned members then pass validation silently; deployments that used `onAbsentMember: fail` must re-express fail-closed as `Chain[FailOnNull, SchemaRegistryValidate, …]` (gate syntax in the user guide migration table; the stale `onAbsentMember` key itself fails binding). Header `onAbsentMember: clear` becomes `Chain[RemoveMemberOnNull, …]`.
- **Compiler configuration (new).** Compilers are no longer config-free: `AvroSchemaCompiler` is `@Plugin(configType = AvroSchemaCompilerConfig.class)` — a typed record, not a map; `preFlightWalk` is optional and defaults to **on, unconditionally** (an OOM opt-out for trusted, profiled deployments, never per-record). Configuration is bound at the **enumerating** site through a StepConfig-shaped `compilerDefaults` list of `{plugin, config}` entries (bound by the proxy's config parser, strictly; open in the formats): filter-wide on the registry named service's config; per-pipeline on the `SchemaRegistryValidate` step as a sibling of `service:`, where each entry **replaces the filter-wide entry for that compiler wholesale** — unrestated fields take built-in defaults, never broader values; compilers not named in the narrower block keep the broader wiring; entries naming unloaded compilers, duplicates and unbindable configs fail startup. Unconfigured deployments pay nothing.
- **Configure-time scope knobs ride `ParseOptions.formatLimits`** (`avro.preFlightWalk`, `0`/`1`, absent ⇒ on); the compiled artifact is wiring-neutral and shared per id. `ParseOptions` is unchanged — `maxProblems` and namespaced `long` keys only.
- Compilers are Kroxylicious plugins (`@Plugin`), discovered by the proxy runtime. Duplicates of identical (raw type, tree type) capability **fail startup**; different ecosystems co-exist; the resolved map is logged. **Token names are unique across loaded compilers**: two compilers reporting the same `TreeType.name()` from different classes fail startup naming both classes and code sources. A **lone third-party compiler replaces the shipped one** for its flavor without error (startup-logged only) — the previous "built-ins always win" behaviour is removed.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`; co-install the format modules.
- Explicit `avroMaxDecodedItems` without an Avro compiler that honours it fails configuration.
- Any raw type whose compiled artifact is a `PayloadParser` is enforced; strictness is the installed parser's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded and control-character-escaped). By default one problem is reported per member (at most 10). The member fails with `SchemaConformanceException` (permanent; not a `RegistryContentException`).
- `ValidationProblem.code` is not a metrics label.

---

## 7. Acceptance criteria and explicitly not doing

Acceptance (each a test):
- step 1: `ValidationProblem` truncates `code`/`locator`/`message` and escapes CR/LF/control chars; `ParseOptions` clamps `maxProblems` to `1..10` and rejects negatives; the `Result` records' contract exercised from the parser side — `Problems` truncates to `MAX_PROBLEMS` and rejects an empty list, `Value` rejects a null root — while `Clear` is never produced by any artifact or by the validation plugin (no code path returns it);
- a `Null` (tombstone/keyless) member is returned by `SchemaRegistryValidate` reference-identical, without parsing or framing checks (absent member passes by default); an `Empty` member fails with `SchemaConformanceException` (zero bytes is not conformant);
- `Chain[FailOnNull, SchemaRegistryValidate, …]` fails a `Null` member permanently naming the gate (integration via test plugins); the framing check never runs when the gate fails first;
- the factory finds compilers only through the initialisation context (a fake context supplying a compiler is used; nothing else is); a compiler reported under both its simple and its fully qualified name is used once;
- two compilers for the same raw type but different `TreeType`s both load and both resolve; a duplicate `(rawType, token)` pair ⇒ startup failure naming both classes and code sources; two compilers reporting the same `TreeType.name()` from different classes ⇒ configuration failure naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing the candidates;
- unsupported raw type ⇒ permanent failure naming it (plugin-level);
- `avroMaxDecodedItems` reaches the item budget (plugin-level bomb payload with a low bound);
- explicit `avroMaxDecodedItems` with no Avro compiler ⇒ configuration failure;
- the filter-wide `compilerDefaults` entry (`preFlightWalk: false`) turns the walk off for every validation-step scope that does not bind its own; a step binding `compilerDefaults` for `AvroSchemaCompiler` replaces the filter-wide entry **wholesale** (an unrestated field takes the built-in default, never the filter-wide value); a compiler not named in the step block keeps the filter-wide wiring;
- a `compilerDefaults` entry naming an unloaded compiler, a duplicate entry for the same plugin, or a config with an unknown key fails startup naming the entry and the loaded names (parse-time diagnostics where the proxy parser owns them);
- a bound wiring is initialised (`initialize` then `create`) exactly once per scope before first `compile`; an enumerated plugin with no bound entry is used as-is (initialisation not called); two scopes binding identical configs produce equal wiring tokens (value equality);
- `avro.preFlightWalk` reaches the artifact through `formatLimits` (bomb-free walk-off path exercised); the default-on walk fires when no entry is configured;
- a throwing `parse()` ⇒ attributed permanent failure (plugin-level);
- a `compile()` that throws any exception type (including a compiler-invented type) ⇒ the registry client surfaces `RegistryContentException` naming the flavor (permanent, poison-cached per (id, flavor)); the re-anchored `SchemaCompiler` interface declares no registry-specific failure type;
- a non-conforming member fails with `SchemaConformanceException`, which is not a `RegistryContentException`, carrying the capped problem list;
- a conforming member is returned reference-identical (zero marshalling);
- a member that is not Confluent-framed ⇒ permanent failure naming the framing expectation;
- `key` and `value` validated independently through separate `ApplyTo` blocks;
- startup log emits raw type → token → class → code source (assert on a captured logger or documented seam).

Not doing:
- No codecs (`2026-12-avro-codecs.md`); no fused single-pass budgeted `DatumReader` (follow-up).
- No `manipulation-framing-glue` / `-apicurio-v2`.
- No canonical format naming across registries (#34, rebased).
- No RE2J (#35). No configurable `StreamReadConstraints` (#20).
- Conformance bounds are scope-resolved at configure time only (filter-wide wiring on the registry service, step wiring on the validation plugin, whole-block replacement); `ParseOptions` carries `maxProblems` and `formatLimits` and nothing else, and no compiler knob is per-record.
- No field-level merging of compiler configs across scopes — whole-block replacement keyed by plugin implementation name; unnamed compilers keep the broader wiring.
- No wiring memoisation or deferred creation in this plan (the value-equal token contract enables both; implementation is a later addition).
- No config-time framing⇄registry check.
- No verbosity knobs (default stays `maxProblems = 1`).
- No `PayloadCodec` convergence onto `Result` (codecs keep their existing failure channel; possible future step, recorded here so it's a decision, not an oversight).
- No lazily compiled flavor artifacts — fetch compiles all loaded flavors (§1.8).
- No additions to `spi.payload` beyond this plan's list (the sealed `Payload` cases, `Result` with `Clear`, the gates and the `PayloadTransform` signature are the presence plan's, untouched here); no deletions or reinterpretations of any existing SPI type.
- No presence-policy rework: sealed `Payload`, presence-aware `PayloadTransform`, gate plugins (`FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`) and the `onAbsentMember` retirement are owned by `2026-12-payload-member-presence.md`; this plan consumes them.
- The validation plugin never returns `Result.Clear` and never creates, rewrites or deletes a member on any path — not even an absent one.
- No validation of header targets (`headersWithKey`) in this plan — record key/value only; header-target validation is a filed follow-up (§5, step 9).
- No `Clear`-short-circuit semantics beyond what the presence plan defines for `Chain` (this plan adds no new `Chain` rule).
- No wire-contract change to the Confluent framing.
- Apicurio stays configuration-only.

---

## 8. Decisions from review

First pass (2026-12-16):
1. `ValidationProblem.code` is kept and decoupled from metrics.
2. The name `ValidationProblem` is settled.
3. The Avro locator is `/` for now.
4. Bounded results are part of the contract (refined by 10).
5. The enforcer failure carries the list.
6. The `SchemaId` test fixture is chosen at implementation time.
7. `SchemaNotFoundException` moves in step 3.
8. There is one options channel with typed common knobs and namespaced `formatLimits`.
9. Avro conformance is the #15 walk, not a reader.

Threat-model review (PR #31, 2026-12-17):

10. `maxProblems` default is 1 with JSON fail-fast; ceiling 10. Peak memory is valued over drip-feeding; the residual is accepted.
11. `SchemaConformanceException` is a sibling of the registry content exceptions, not a child.
12. `formatLimits`: negative values are rejected; keys are checked at configure time against loaded compilers.
13. `ValidationProblem` bounds and escapes its own fields; callers truncate defensively.
14. Discovery goes through the runtime's plugin registry via the #33 `ServiceFactory` context (a prerequisite), never a private `ServiceLoader`. Replacing a compiler is accepted (the Proxy User owns the classpath). Multi-compiler resolution is #34.
15. The json-jackson2 untrusted-schema threats are recorded. RE2J is deferred to #35; `StreamReadConstraints` are pinned now.
16. The scope widening is recorded in the threat model and in #12.
17. The codecs are split out. Cross-registry tag confusion, the codec allocation bound, the codec cache bound and the `CodecTag` javadoc are handled in `2026-12-avro-codecs.md`.

Second design review (2026-12-17) — the §3 walkthrough:

18. The duplicate-capability failure is keyed on `(rawSchemaType, TreeType)`, not on raw type. Same capability twice ⇒ startup failure naming both classes and code sources; different ecosystems (Jackson 2 + Jackson 3) co-exist. The registry does not pick a "winner"; the consumer declares its flavor (`treeType` config or unique-loaded default, §1.9), and ambiguity fails loudly at configure/startup.
19. `SchemaCompiler` carries `TreeType treeType()`; `TreeType` is an open interface with value equality — a proxy for the parsing library's top type, as `Class<JsonNode>` cannot be for Avro/Protobuf. Built-in singletons live in `manipulation-schema-model` alongside the interface (`Jackson2`, `Jackson3`, `AvroGeneric`, `ProtobufDynamic`); schema-dependent ecosystems are parametric records (`AvroSpecific(fingerprint)`, `ProtobufCompiled(descriptorId)`); third-party ecosystems implement the interface in their own modules. Tokens never reference tree classes.
20. `SchemaConformance` is not introduced. The artifact **is** the head parse operation: `spi.payload.PayloadParser<T>.parse(ByteBuffer, ParseOptions) → Result<T>`, `Result` sealed over `Value<T>(T root)`, `Problems(List<ValidationProblem>)` and — after the payload-member-presence rework — `Clear`. The reference to `Class<T>` at the boundary is erased; the token is what correlates caller and artifact.
21. "Parse, don't validate" is uniform: a parse failure and a conformance failure travel the same channel (`Problems`). `parse` is the method name; validation is the expected side-effect. The same vocabulary serves the registry artifacts and the payload plugin. The problem vocabulary and `ParseOptions` move into `spi.payload`; `SchemaConformanceException` lands in `spi.error` as a permanent, sibling-of-content-failures type carrying the capped list.
22. The SPI changes are additive and made by explicit owner decision (the earlier "no edits under `spi.*`" constraint is lifted). `PayloadCodec` converges onto `Result` is considered and explicitly **not** done — it would reopen the codec failure-categorisation work for no requirement yet.
23. The record-scope `SchemaRegistryEnforce` is **deleted** in favour of the payload-scope `SchemaRegistryValidate` inside an `ApplyTo` block. This removes the validate-only code path that forced the allocation-free-walk dilemma, reclaims ADR 0018's benchmark premise, and halves every rule implementation. ADR 0018 is superseded in step 8 (owner decision); the gate is waived; benchmarks continue as a non-gating follow-up.
24. The Avro parser runs the allocation-free walk first (bounded, discard-only), then the materialising read; the walk is construction-time-configurable within the parser, on by default ("configurable" never means "optionally bounded"). The double-decode cost is accepted deliberately; a fused single-pass budgeted `DatumReader` is a follow-up. (Configuration mechanism superseded by 41 — scope-configurable per §4.8; on-by-default unchanged.)
25. Fetch-time eager compilation is kept, now once per loaded flavor for the raw type (single-flavor deployments pay exactly what they pay today); compilation never happens on a record thread. Negative/poison cache keys on `(schemaId, TreeType)`.
26. Every subsequent payload stage after the parser is the existing `PayloadTransform`; the carried `Value` tree is the very tree handed to `Payload.tree(...)` — the `Result` vocabulary is the shared result tree of the head operation, and the existing `Chain`/zero-marshalling memoisation is untouched.
27. Renames are contained: plan title updated; no module renames; plugin name is `SchemaRegistryValidate` (changeable at step 6 if a better name emerges, recorded in #12 either way).

Threat-model follow-up review (2026-12-17, against the module READMEs):

28. **Token uniqueness is enforced separately from capability uniqueness.** Two loaded compilers reporting the same `TreeType.name()` from different classes fail configuration naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing candidates. The loud-failure guarantee holds for the string-matching path, not just for value equality (§1.2, §1.9, §3; acceptance-tested).
29. **Threat rows are specified per module in §4.7**, replacing sketches: schema-model carries the untrusted-input rows only (compile-time resource exhaustion from hostile registry content; peak pre-truncation validator allocation; cross-registry `ContentId` confusion); the SPI README records that `SchemaConformanceException` messages carry bounded, escaped, **unredacted** payload-derived fragments; the avro-generic README is a threat model, not a feature list. (The per-module row layout is re-cast by 33 — compiler/peer/shadowing rows are deleted, not moved.)
30. **"Built-ins always win" is removed, not reworded.** The lone-third-party-compiler replacement is the root accepted risk (classpath ownership, startup-logged transparently); per the plugin-trust policy (33) it is stated in Architecture and decisions, not tabulated as a threat row.
31. **The fail-closed tombstone policy loss moved owners.** Originally recorded here as a silent upgrade hazard of this plan ("payload steps are never invoked for absent members"). The payload-member-presence plan retired `onAbsentMember` first: the old key fails binding (loud), absent members transit as `Payload.Null` and pass validation by default, and fail-closed is `Chain[FailOnNull, …]`. The residual hazard is a *valid* configuration omitting the gate — documented in #12 and the user guide (§1.9, §4.7 step 6, §6), and acceptance-tested via the gate composition (§7).

Payload member presence rework (2026-12-17, against `2026-12-payload-member-presence.md`):

32. **This plan executes after the payload-member-presence plan** (its sequencing note makes that plan land first). The presence plan creates the sealed `Payload` cases, the `Result` vocabulary (`Value` | `Problems` | `Clear`), the presence-aware `PayloadTransform`, the gate plugins and the `onAbsentMember` retirement. This plan's step 1 keeps only the parser vocabulary (`PayloadParser`, `ValidationProblem`, `ParseOptions`, `SchemaConformanceException`); the `Result` records' contract tests live with the presence plan and are re-exercised from the parser side (§5 step 1, §7). Its step 5 outcome is this rework.
33. **Plugins are trusted (presence plan, P5).** Compiler/third-party/artifact/shadowing rows are deleted from per-module threat tables and collapsed to the root accepted-risk statement (classpath ownership), stated once in root docs and each module's Architecture and decisions. Engineering controls (call-site `RuntimeException | StackOverflowError` mapping; sibling-exception poison isolation; startup log; duplicate-capability and token-uniqueness failures) are recorded there or as tests, not as threat rows. Threat tables carry untrusted-input rows only; untrusted-input handling is unchanged.
34. **Presence semantics of the validation plugin.** `Null` members are returned reference-identical (tombstones pass validation by default — the `skip` semantics reached by composition, presence plan §1.5/§2). `Empty` members are *validated* — they exist, and the strict parse of zero bytes fails, so the member fails permanently. **This decision is made here, not dictated by either plan** (neither decides `Empty` for this plugin): fail-closed was chosen because a present-but-empty member is not a tombstone and silently passing it would be a parse bypass; a Proxy User who wants empty-members to pass expresses it by gating, not by plugin default. `Clear` is never produced by parsers or by the plugin. (Owner override welcome; reversing this is a one-line change plus tests.)
35. **Migration hazard is restated, not inherited:** `onAbsentMember` fails binding (presence plan's loud backstop); the fail-closed tombstone policy is `Chain[FailOnNull, SchemaRegistryValidate, …]`; the residual risk is a valid config without the gate — documented in #12 and the user guide, not a threat row. The user-guide migration table (presence plan §1.5) is the source; the example here and the release notes use the gate form.
36. **Nothing other than step 1 is respecified** (the presence plan's sequencing note, honoured): §1.2–1.6, §1.8, §1.10, §3 (beyond the trusted-policy reword) and the step structure are unchanged; the edits are presence knock-ons and trust-policy knock-ons only. The `docs/spi-compatibility.adoc` entries for both plans are recorded together as pre-freeze additions (step 7), not twice.
37. **Header-target validation is out of scope here** (record key/value only): the presence model makes `headersWithKey(<name>)` a legal target with the same `Null`-pass-through semantics, and a follow-up is filed (§5, step 9).
38. **Step-1 acceptance criteria re-scoped** to the parser vocabulary plus the presence behaviours the plugin exhibits (Null pass-through, Empty-fails, gate-composed fail-closed, `Clear` never produced) — see §7.

Compiler configuration rework (2026-12-17, against the revised `2026-12-service-factory-context.md`, PR #36):

39. **Compilers declare configuration now.** `@Plugin(configType = Void.class)` was the honest annotation for a classpath-enumerated, config-free plugin — and the reason no config could ever reach a compiler (`pluginInstance` binds nothing; it instantiates provider singletons). Configuration now flows the way it flows for KmsService: bound at the **enumerating site** via a StepConfig-shaped `compilerDefaults` list of `{plugin, config}` (open in the formats), parsed strictly by the proxy's config parser, then injected through the two-phase contract.
40. **The two-phase contract: `initialize(Object) → CompilerInitialization`, then `create(CompilerInitialization) → SchemaCompiler`.** Phase 1 is cheap, pure and validating; phase 2 returns the compiling instance; the enumerated factory instance is never used for work. `CompilerInitialization` is opaque and **value-equal** — deliberately, because value equality is the wiring identity a later memoisation keys on (identical overrides across pipelines ⇒ one wired instance). Deferred creation and memoisation are specified so they can be added without SPI changes; neither is implemented (§7).
41. **The walk toggle is scope-configurable, never per-record.** Shape 2: the artifact is wiring-neutral and shared per (id, flavor); the step translates its resolved wiring to `formatLimits["avro.preFlightWalk"]` (`0`/`1`, absent ⇒ on) at configure time; `ParseOptions` still carries only `maxProblems` and `formatLimits`. The KmsService prior art (`kms:` + `kmsConfig:`) fixes placement: the block is a sibling of `service:` on the consuming step (`SchemaRegistryValidate`), with the filter-wide default on the registry named service's config (`services[registry].config.compilerDefaults`).
42. **`compilerDefaults` is a `{plugin, config}` list — open in the formats**, bound natively by the proxy parser (`@PluginImplName(SchemaCompiler.class)` + `@PluginImplConfig`), not a `Map<String,Object>` bound by hand, and not a closed typed per-format record. Placement sibling-of-`service:` was chosen over nesting under `service:` (A over B).
43. **Whole-config replacement, keyed by plugin implementation name.** A narrower entry replaces the broader entry for that compiler **as a unit** — unrestated fields take built-in defaults, never broader values; no field merging (configs need not be flat scalar maps); compilers not named in the narrower scope keep the broader wiring; verbose restatement accepted.
44. **Deferred instantiation and memoisation are contracts, not code.** Wirings may be built at step configure time (pipeline-specific) rather than only filter init, and identical tokens are memo-key candidates; implementing either later changes the enumerator internals, not the SPI.

Compile failure contract (2026-12-17):

45. **`SchemaCompiler.compile(...)`'s failure contract allows it to throw whatever it needs — wrapping as `RegistryContentException` is the caller's job, not the compiler's.** Not every use of a `SchemaCompiler` involves a schema coming from a registry (the codec plan's scheduled uses, and any future non-registry caller, compile schemas obtained elsewhere), so a registry failure type cannot be part of the compiler contract. The re-anchored `schema.model.SchemaCompiler` drops the `throws RegistryContentException` clause; the registry client wraps whatever `compile` throws into `RegistryContentException` at the fetch seam (poison-cached per (id, flavor), §4.2) with the same shape as the parse-side `parse()` mapping (§4.4); the javadoc obligations are split so `compile` (unrestricted failure type, caller wraps) and `parse` (never throws for non-conformance) are distinguished (§1.2, §3); acceptance-tested via the throwing-`compile` criterion (§7) and recorded in the release notes (§6).
