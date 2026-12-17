# Plan — Format-module extraction and payload-scope schema validation

**Status:** proposed; nothing implemented. Elaborated 2026-12-17 (second pass) with per-step implementation notes in §9 and acceptance criteria mapped per step (§7); nothing here is started. PR #15 merged 2026-12-16 (`cad74c5`); this plan executes against `main`. Reworked 2026-12-17 after a second design review (token-keyed compiler resolution; the artifact becomes an SPI `PayloadParser`; the record-scope enforcer is deleted). It builds on ADR 0014 (format-module naming and packaging, partially superseded here), ADR 0016 (framing-family modules, partially superseded here), ADR 0017 (client failures and caching) and ADR 0018 (schema-registry enforcer scope — **reopened and superseded here**). The Avro **codecs** (`RawAvroCodec`, `RegistryAvroCodec`, `ConfluentAvroCodec`) are split out into the companion plan `2026-12-avro-codecs.md`, which starts once step 5 here has landed. This plan creates `manipulation-format-avro-generic` with the compiler and its parser artifact only.

**Prerequisite:** #33 (issue; gives `ServiceFactory.create` an initialisation context exposing the runtime's `pluginInstance` / `pluginImplementationNames`). Compiler discovery uses it (§3); this plan does not duplicate the runtime's plugin loading. **Steps 1–2 can land before #33; step 3 and everything after it are blocked until #33 merges.** There is no separate #33 plan file — issue #33 is the specification.

**Scope constraints (owner decision, 2026-12-17).** An earlier revision of this plan declared `manipulation-records` / `manipulation-spi` off-limits. That constraint no longer holds: SPI changes in this plan are made by explicit owner decision, and are **additions only** — no deletions, no reinterpretation of existing types. `manipulation-records` is untouched. `docs/spi-compatibility.adoc` records the additions as pre-freeze additions (step 7). The freeze still has not been designated; relocation remains free now and painful later.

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

- `manipulation-spi` gains the payload validation vocabulary (§1.7): `spi.payload.PayloadParser`, `spi.payload.Result`, `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`, and `spi.error.SchemaConformanceException`. Additions only.
- `manipulation-schema-model` depends on `manipulation-spi` **only** (for exceptions). It knows nothing about framings, encodings, Jackson or Avro.
- Format and framing modules depend on `manipulation-schema-model`. Framing modules never depend on format modules. A format module may depend on a framing module only for (framing × encoding) codec shells (the codec plan), never the reverse.
- `manipulation-schema-registry` hosts the payload-scope validation plugin (§1.9); it no longer ships the record-scope enforcer.

### 1.2 New module: `manipulation-schema-model`

Unfrozen library, published with the project version, **not a plugin**. One purpose: *the schema model a registry serves, below any framing family and above any format.* Package `io.github.tombentley.kroxylicious.manipulation.schema.model`:

| Type | Kind | Notes |
|---|---|---|
| `SchemaId` | interface (open) | One registry-id namespace. `String describe()`; implementations are immutable records with value equality. §1.6. |
| `TreeType` | interface (open) | Identifies *the tree ecosystem* an artifact speaks — a proxy for "the top type of the format parsing library X", needed because Avro and Protobuf have no usable top type and Jackson 2/3 split their trees. Value equality is the contract; `String name()` is a stable lower-case config/log token (built-ins: `jackson2`, `jackson3`, `avro-generic`, `avro-specific`, `protobuf-dynamic`, `protobuf-compiled`). Implementations are immutable: singletons for scalar ecosystems (`Jackson2`, `Jackson3`, `AvroGeneric`, `ProtobufDynamic`), parametric records for schema-dependent ones (`AvroSpecific(String fingerprint)`, `ProtobufCompiled(String descriptorId)`; the latter two are not config-selectable). `describe()` for logs; never used for control flow. Third parties implement it in their own modules; equality holds only within a class. **Tokens must be unique among loaded compilers: two loaded compilers reporting the same `name()` fail configuration, naming both classes and their code sources (§3).** |
| `SchemaCompiler` | interface | A Kroxylicious plugin interface: implementations are `@Plugin(configType = Void.class)` and registered in `META-INF/services` (§3). `String rawSchemaType()` (case-insensitive), `TreeType treeType()` — the ecosystem this compiler's artifacts speak — `Object compile(SchemaId key, String schemaText)` (key for attribution only), `Set<String> formatLimitKeys()` (the `formatLimits` keys its artifacts honour; default empty). **`void configure(String optionsJson)`** (default no-op): called once at startup, before any `compile`, with the compiler's `compilerOptions` subtree as compact JSON (or `null` when none is configured) — this is the parser-specific configuration channel (§4.5). The javadoc states the **obligations** (§3): bind options strictly — unknown keys, wrong types, unparseable input, and non-`{}` input for a compiler that declares no options are all fatal at startup; after `configure` returns the options are immutable; a second call throws `IllegalStateException`. |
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

1. **Strict parse** through a `JsonFactory` pinned with fixed `StreamReadConstraints` — pinned in §9.4 (Jackson 2.22 defaults, restated and pinned by tests; Proxy User configurability is #20). Strict UTF-8 with a single tolerated leading BOM; `FAIL_ON_TRAILING_TOKENS`, `FAIL_ON_READING_DUP_TREE_KEY`, `USE_BIG_DECIMAL_FOR_FLOATS`; 2020-12 dialect default via `SpecVersionDetector.detectOptionalVersion(node, true)`; `DisallowSchemaLoader` — **shared with `JsonCodec`'s parse path**, one strict-mapper implementation per flavor module, so the codec and the parser can never drift.
2. **networknt validation** of the parsed tree against the compiled `JsonSchema`: `validate(JsonNode)` ⇒ `ValidationProblem(m.getCode(), rfc6901(m.getInstanceLocation()), m.getMessage())`, sort by `(locator, code)`, truncate to `options.maxProblems()`; the default (`maxProblems == 1`) path validates against the fail-fast-compiled schema, `maxProblems > 1` re-wraps per call via `JsonSchema.withConfig(… failFast(false))` (decision 37, §9.4); annotation collection off. A parse failure is itself a `ValidationProblem("parse", "/", rootMessage)`.

The artifact returns `Result.Value(node)` or `Result.Problems(≤ maxProblems, ≤ MAX_PROBLEMS, control-char-escaped)`. It never throws for a bad payload; semi-trusted-artifact mapping (§4.4) still applies at the call site.

Also gains: nothing else. `JsonSchemaConformance` as a separate class does not exist. New code goes in the module root package; transformations stay in their own packages (ADR 0014). Do **not** redo the PR #15 rename (`7571916`).

### 1.5 `manipulation-format-avro-generic`, new (compiler and parser only)

- `AvroSchemaCompiler` (moved). `@Plugin`, SL-registered, `treeType() = AvroGeneric`. `Schema.Parser` per call. Its artifact is a **`PayloadParser<Object>`** (top type `java.lang.Object`; the token, not the class, identifies the ecosystem) exposing the parsed `Schema` for the codec plan. `formatLimitKeys() = {"avro.maxDeclaredItems"}`.
- The parser's `parse(buffer, options)` runs, in order: **(a)** the allocation-free `BinaryDecoder` walk from #15 — bounded by the item budget (`formatLimits["avro.maxDeclaredItems"]`, default 1,000,000, `0` disables) and `MAX_AVRO_DEPTH` (1024), discarding values, so it cannot allocate proportionally to attacker-declared repetition counts; **configurable as a real, deployment-time configuration**: the shipped `AvroSchemaCompiler` binds `preflightWalk` (default `true`) from the service config's `compilerOptions` at startup — e.g. `compilerOptions: { avro-generic: { preflightWalk: false } }` (§3, §4.5); there is no per-record way to disable the walk — and **on by default**; a payload leftover ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s) after the value")`; a decode failure ⇒ `ValidationProblem("decode", "/", rootMessage(e))`. **(b)** The materialising read into `GenericRecord`/datum tree, which can no longer declare repetition the walk didn't already bound; an `IOException | RuntimeException` there maps to the same `("decode", "/", …)` problem shape. From the outside the outcome is uniform: either `Problems` (a bounded list; the record is failed) or `Value(root)`.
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

The artifact that used to be "compiler product = conformance checker" **is** the parse operation. New types in `manipulation-spi`:

```java
// spi.payload
public interface PayloadParser<T> {
    /** Parses the buffer; never throws for a non-conforming payload. At most options.maxProblems()
     *  problems; a full list may mean more exist. */
    Result<T> parse(ByteBuffer buffer, ParseOptions options);
}

public sealed interface Result<T> permits Result.Value, Result.Problems {
    /** The parsed tree; the buffer's remaining bytes were consumed exactly once. */
    record Value<T>(T root) implements Result<T> {
        public Value { java.util.Objects.requireNonNull(root, "root"); }
    }
    /** One or more problems; never empty; bounded by ParseOptions#maxProblems (and by MAX_PROBLEMS). */
    record Problems<T>(List<ValidationProblem> problems) implements Result<T> {
        public Problems {
            if (problems.isEmpty()) throw new IllegalArgumentException("problems must not be empty");
            problems = java.util.List.copyOf(problems);
            if (problems.size() > ParseOptions.MAX_PROBLEMS) {
                problems = problems.subList(0, ParseOptions.MAX_PROBLEMS);
            }
        }
    }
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
- **One result vocabulary, sealed.** `Result<T>` is permitted only `Value` and `Problems`. Third parties emit both; nobody extends the hierarchy. The same vocabulary is shared by the compiled-schema artifacts and by the validation plugin; this is why the problem types live in the SPI rather than in `manipulation-schema-model` — they *are* payload-pipeline currency now.
- **`ValidationProblem` bounds itself.** The compact constructor rejects nulls. It truncates `code` to 64, `locator` to 256 and `message` to 512 characters (with a trailing `…`). It **escapes control characters** (CR/LF included) as `\uXXXX`. Locators and messages carry payload-derived content (property names, possibly personal data) into produce responses and logs; the bound and escaping hold regardless of which artifact produced the problem.
- **`maxProblems` defaults to 1** and is clamped to `1..MAX_PROBLEMS` at construction; the ceiling is absolute. `formatLimits` holds namespaced `long` keys, defensive-copied and unmodifiable; `0` disables a bound; negative values are rejected at construction (`IllegalArgumentException`).
- **Keys** are ignored by artifacts that don't own them; the fail-closed check sits at the **caller, at configure time** (§1.9), validated against the selected compilers' `formatLimitKeys()`.
- **Bounded, deterministic lists.** Implementations sort by `(locator, code)` and truncate to `maxProblems`. Callers still do `List.copyOf` and defensive truncation — the cap bounds what is retained, not peak allocation inside a validator (§1.4, §1.5).
- **`code`** is a token for logs and attribution; **never a metrics label**.
- **`locator`**: RFC 6901 Pointer (JSON) or `/` (Avro). Opaque to the engine.
- **Never throws** for non-conformance. Because artifacts are semi-trusted, the plugin maps `RuntimeException | StackOverflowError` from `parse()` to a permanent failure attributed to the step, as the client does for compile.
- **`SchemaConformanceException extends PermanentTransformException`**, sibling of `RegistryContentException` — deliberately not a registry content failure: the client's poison cache keys on that type, and a payload fault must never be typed as a registry fault. Exception-level attribution (which pipeline step) comes from the pipeline's step attribution; messages carry the joined problems.
- **Not surfaced:** networknt `OutputFormat`, debug/annotation output.

### 1.8 Fetch compiles all loaded flavors; the map is keyed `(rawType, TreeType)`

Compilation is a compile-at-fetch-time affair that must never happen on a record thread. Fetch-time eager compilation is kept, with the key widened. Caching is two-tier, preserving today's TTL semantics exactly — now per flavor:

- **Positive entries** are cached in the LRU by id alone, as today, with no TTL (ids are immutable); `maxCacheEntries` bounds them. The entry carries the unmodifiable `TreeType → artifact` map.
- **Compile poison is a separate TTL'd cache keyed `(schemaId, TreeType)`** — today's poison-entry semantics with a per-flavor key. Before compiling a flavor at fetch time, the client consults this cache; a hit records the cached failure as that flavor's outcome without recompiling; a miss compiles once and inserts into it on failure. Entries expire after `negativeCacheTtl`; they count toward `maxCacheEntries`; `0s` disables them. A flavor whose compiler fails to compile is recorded as failed in the entry either way (with the failure message, not the `Throwable`), so consumers of that flavor get `RegistryContentException` naming the flavor at `compiledAs` — fail closed — while other flavors of the same id are compiled and served normally. Validation faults (`SchemaConformanceException`) are never typed as registry content failures, so no record-time outcome can poison a schema id at all.
- **404s are negatively cached by id alone** (there is no flavor for "no schema"), unchanged; **transport failures are never cached**, unchanged.
- **An id whose raw type has no loaded compiler** yields an entry with an empty flavor map, cached without a TTL like any positive entry; `compiledAs` throws `RegistryContentException` naming the raw type (and listing the loaded tokens). No compiler means permanent failure at the call site, never a fetch storm.
- At fetch, the client compiles the schema text **once per loaded compiler for the raw type** (usually exactly one — the single-flavor deployment pays exactly what it pays today, including the poison-on-failure-per-TTL behavior).
- The validation plugin's `compiledAs(PayloadParser.class, token)` resolves its flavor's artifact from the map.
- Laziness was considered and rejected: compiling on first use would either happen on a record thread or force a second round-trip seam; for the deployments this project targets, eager per-flavor compile at fetch time is strictly simpler and costs one artifact per loaded flavor per id.

### 1.9 The record-scope enforcer is deleted; validation is a payload plugin

`SchemaRegistryEnforce` (record scope) is **deleted**, not recast in place and not kept for "later". Validation ships as a payload-scope plugin, `SchemaRegistryValidate`, configured in an `ApplyTo` step against the members to validate — key and value independently, in whatever pipeline the Proxy User assembles around it:

```yaml
- plugin: ApplyTo
  config:
    recordMember: recordValue      # recordKey | recordValue | headersWithKey(<name>)
    onAbsentMember: skip           # optional; skip (default) | fail | clear — ApplyTo's own policy, not the plugin's
    via:
      plugin: SchemaRegistryValidate
      config:
        service: registry            # required; SchemaRegistryClientFactory named service
        avroMaxDecodedItems: 1000000 # optional; default 1000000; 0 disables (mapped to formatLimits)
        treeType: avro-generic       # optional; see below
```

Validating key and value means two `ApplyTo` blocks (the grammar targets exactly one member per block); each nests its own `SchemaRegistryValidate`:

```yaml
- plugin: ApplyTo
  config:
    recordMember: recordKey
    via:
      plugin: SchemaRegistryValidate
      config: { service: registry }
- plugin: ApplyTo
  config:
    recordMember: recordValue
    onAbsentMember: fail           # optional fail-closed tombstone policy, re-expressed here
    via:
      plugin: SchemaRegistryValidate
      config: { service: registry }
```

- **Validation is observe-only.** The plugin strips the framing inline (magic byte + 4-byte id; a member that is not Confluent-framed fails permanently with a legible message, as today), parses only the post-frame bytes with the schema's `PayloadParser` for the configured flavor, and **returns the member payload reference-identical** on success — no copy, no re-encode, no write. On failure it throws `SchemaConformanceException` (permanent). There is no re-encode path and no `CodecTag` interaction. The fetch+check runs as today's record-scope plugin ran it: the member bytes are copied on the calling thread (record buffers may not escape the invocation) and the check completes on the client's fetch executor (or inline when the schema is cached); the returned stage never blocks the caller.
- **`onAbsentMember` and `recordMembers` disappear** — payload steps are never invoked for absent members (the pipeline skips them), and targeting is expressed by the `ApplyTo` block's `recordMember`, not the plugin. **Migration hazard:** a deployment that relied on `onAbsentMember: fail` to reject tombstoned members loses that fail-closed policy **with no configuration error** — the new config simply does not express it. It **is** re-expressible, though: `ApplyTo` itself carries `onAbsentMember: fail`, which fails the record when the targeted member is absent (attributed to the `ApplyTo` step, before the nested step ever runs). Migration note and user-guide example must say this explicitly: wrap the nested `SchemaRegistryValidate` in an `ApplyTo` with `onAbsentMember: fail`. Deployments that don't re-express it silently lose the tombstone policy. Recorded in #12 and the user guide; see §6.
- **`treeType`** is optional. When absent, the plugin must disambiguate at configure time, and the rule is deliberately global: **if any raw type has more than one loaded compiler while `treeType` is absent, the plugin fails startup, naming each ambiguous raw type, the candidate classes (and their code sources), and telling the Proxy User to set `treeType`.** This is decidable at configure time from the resolved compiler set (§3) and is the loud failure the "ambiguity only ever fails" design wants — it does fail deployments that load two flavours but never validate that raw type, and that is accepted and documented (the alternative, deferring to fetch time, means discovering misconfiguration on a record instead of at startup). When present, it is matched against the loaded compilers' tokens by `name()`: an unknown name fails configuration, listing the supported names; a token matching more than one loaded class fails configuration naming the candidate classes (belt and braces — token uniqueness is enforced at resolution, §3). Resolution results reach the plugin through the public accessor on the client (§3). This is what "so long as we somehow know which to use" resolves to: the consumer declares its ecosystem, and ambiguity only ever fails loudly.
- **`avroMaxDecodedItems`** (when configured) becomes `formatLimits["avro.maxDeclaredItems"]`. If set explicitly and no loaded compiler declares `avro.maxDeclaredItems` (per its `formatLimitKeys()`), configuration fails with `PluginConfigurationException` naming the loaded compilers and the keys they declare (or stating that none is loaded). A Proxy User bound can no longer silently no-op because the Avro module is missing or replaced (unchanged intent). When unset, the plugin passes the default (`1000000`) explicitly — never absent — so behaviour is identical without an Avro compiler on the classpath (the key is ignored by artifacts that don't own it).
- **ParseOptions are built at configure time**: `maxProblems = 1` (no verbosity knobs; §7), `formatLimits` as above. Defensive truncation to `MAX_PROBLEMS` at the call site regardless — callers never trust an artifact's list length.
- **Unknown raw types** remain a permanent failure naming the type, now via `compiledAs` throwing (§1.2).
- **Scope change, recorded:** any raw type whose compiled artifact is a `PayloadParser` the plugin can use is enforced, and enforcement is only as strict as that parser. Accepted (plugins are semi-trusted; the Proxy User owns the classpath). Recorded in the plugin's threat model and in #12.
- **ADR 0018 is reopened** (owner decision, 2026-12-17): the recast is no longer benchmark-gated — the benchmark motivation dissolved once validation became a payload plugin on the unified `Payload`/`Result` semantics, and keeping a second record-scope path "until benchmarks" duplicates every rule exactly once per family. The gate is waived; a non-gating validation benchmark is filed as a follow-up. ADR 0018 is superseded in step 8, not by a separate plan.
- **Documented follow-up:** the plugin currently parses `member.bytes()` and never reuses a tree already carried by the payload (`PayloadContext` offers no peek-before-parse). Tree-reuse via a held flavor codec is a filed follow-up; when it lands, a `Chain` that already parsed (e.g. `JsonRemoveProperties` → `SchemaRegistryValidate`) pays one networknt walk instead of a decode.

### 1.10 `SchemaValidation` is deleted, not moved

As before: the Avro and JSON halves become the artifacts' `parse()` implementations. The joint façade has no remaining home; the wrong-kind `IllegalArgumentException` path dies (unknown raw type ⇒ `compiledAs` throwing; any other artifact class mismatch ⇒ same).

---

## 2. Moves

| From (`manipulation-framing-confluent`) | To | Notes |
|---|---|---|
| `registry/SchemaCompiler`, `registry/SchemaEntry` | `manipulation-schema-model` | `int schemaId` → `SchemaId`; `treeType()` added; javadoc re-anchored |
| `registry/AvroSchemaCompiler` | `format-avro-generic` | artifact becomes `PayloadParser<Object>`; tests move |
| `registry/JsonSchemaCompiler` | `format-json-jackson2` | artifact becomes `PayloadParser<JsonNode>`; tests move |
| `registry/exception/*` | `manipulation-schema-model` (pkg `…schema.model.exception`) | unchanged semantics; ids become `SchemaId` |
| — (new) | `spi.payload.PayloadParser`, `spi.payload.Result`, `spi.payload.Value`/`Result.Problems`, `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`; `spi.error.SchemaConformanceException` | step 1 |
| `validate/SchemaValidation` | **deleted** | walk + `ItemBudget` + `MAX_AVRO_DEPTH` + `DEFAULT_MAX_AVRO_ITEMS` move with the Avro half |
| `SchemaRegistryEnforce` (manipulation-schema-registry) | **deleted** | replaced by `SchemaRegistryValidate` (§1.9) |
| `framing/ConfluentFraming` | stays | `ContentId` (new type, created in step 3) minted at the fetch seam |
| main SL file (built-ins) | split | re-created per format module; the framing module ships none |
| test SL file (`BombCompiler`) | dropped | resolution tests pass compilers explicitly to `SchemaCompilers`; factory tests use a fake initialisation context |
| `package-info.java` files | move with their packages | re-anchored |
| plugin README / FR rows / docs (enforcer) | rewritten | FR-SR-01 reworded to payload-plugin enforcement; migration notes in #12 and user guide; full sweep enumerated in step 6b (demo, IT, docs pages, SDK/IT READMEs) |

---

## 3. Compiler discovery, through the runtime's plugin registry

Discovery is the Kroxylicious runtime's job, and this plan does not duplicate it: there is no private `ServiceLoader` anywhere.

- Format modules ship `@Plugin(configType = Void.class)` compilers listed in `META-INF/services/…schema.model.SchemaCompiler`. The runtime discovers them exactly like any other plugin: its class loader, its once-per-interface load, its ambiguous-name handling.
- **`SchemaRegistryClientFactory.create(config, context)`** (#33) enumerates `context.pluginImplementationNames(SchemaCompiler.class)` and instantiates each through `context.pluginInstance(...)`. It de-duplicates by `Class`, because the runtime reports both the simple and the fully qualified name of each class.
- **Parser-specific configuration flows through the named service config, not the plugin framework.** The factory's config gains an optional `compilerOptions` map keyed by compiler token — `{ avro-generic: { preflightWalk: false } }` — whose values are arbitrary YAML objects stored verbatim. The factory serializes each configured subtree to compact JSON and passes it to that compiler's `configure(String)` **after instantiation and before building `SchemaCompilers`** (so before any compilation and before the startup log). Fail-closed semantics: a `compilerOptions` key that matches no loaded compiler's token ⇒ startup failure naming the stray key and the loaded tokens; a compiler whose `configure` throws ⇒ startup failure naming the token and the cause; a compiler with no options configured gets `configure(null)` (its defaults). Options are bound and frozen at startup, never read per record; the startup log reports, per flavor, the **keys** of the bound options (never values). This is what makes parsers configurable without giving the schema-model module a Jackson dependency and without inventing a plugin-config surface for classpath-discovered plugins (decision 43).
- It hands the compilers to `SchemaCompilers` (§1.2), which builds the immutable case-insensitive `(rawSchemaType, TreeType) → SchemaCompiler` map. **A duplicate (raw type, token) pair fails configuration**, naming both classes **and their code sources**. Two compilers that claim the *same* capability fail; two that claim different ecosystems (Jackson 2 and Jackson 3 for `JSON`) co-exist. This replaces both behaviours: today's "built-ins always win", and the intermediate plan's single-compiler-per-raw-type rule.
- **Token uniqueness is enforced separately from capability uniqueness.** `name()` is matched by string in configs and logs, and `TreeType` equality holds only within a class, so two third-party ecosystems could both claim the same token (say `avro-generic`) without tripping the `(rawSchemaType, TreeType)` duplicate rule — leaving a `treeType:` config with two string-equal candidates. The resolver therefore also fails configuration when two loaded compilers report the same token name, naming both classes and their code sources, exactly as for duplicate capabilities. A `treeType:` config naming a shared token fails configuration listing the candidate classes. (Related: #34, canonical cross-registry format naming.)
- **Startup log** of the resolved map: raw type → token → class → code source (jar).
- **Resolution results are exposed for configure-time checks.** The factory-built `SchemaCompilers` is retained by the client; `SchemaRegistryClient` gains a public `compilers()` accessor, and `SchemaCompilers` gains the query API plugins may rely on: `knownTokens()` (the `name()` of every loaded `TreeType`), `tokensFor(String rawSchemaType)` (case-insensitive), `declaresFormatLimitKey(String key)` (union over loaded compilers' `formatLimitKeys()`), `formatLimitKeys()` (the union itself) and `byRawType()` (raw type → loaded tokens, ci-insensitive — backing the startup log and diagnostics). The plugin-facing checks (§1.9) are built exclusively on this API; no plugin performs discovery of its own. `SchemaCompilers.of(Collection<SchemaCompiler>)` — static, the single build path — throws `IllegalArgumentException` carrying the full diagnostic message (duplicate capability or token collision, naming both classes and their code sources); callers at the plugin boundary wrap it into `PluginConfigurationException`. schema-model itself stays Kroxylicious-free: the factory builds `SchemaCompilers.of(...)` inside `SchemaRegistryClientFactory.create(...)` and maps the failure there.
- No compiler for a raw type ⇒ `SchemaEntry` carries an empty flavor map ⇒ `compiledAs` throws `RegistryContentException`; the payload plugin fails that member permanently, naming the raw type (§1.9).
- **Obligations in the `SchemaCompiler` / `PayloadParser` javadoc:** no I/O and no external resolution (NFR-SEC-01), bounded compile, bounded result, never throw for non-conformance, thread-safe.
- **Accepted risk:** a lone third-party compiler for a (raw type, token) pair, installed without the shipped module, replaces the shipped behaviour for that flavor. It might, for example, resolve remote `$ref`s, or ignore `avro.maxDeclaredItems`. Plugins are semi-trusted and unsandboxed; the Proxy User mitigates by owning their classpath, assisted by the startup log. Recorded in `manipulation-schema-model`'s threat model.
- Shading: add "never shade `META-INF/services/…SchemaCompiler`" to #24.

---

## 4. Notes and sharp edges

### 4.1 Artifact = compiler product = the head parser
One object with two typed views: `compiledAs(PayloadParser.class, token)` at call sites, and the concrete type (`AvroSchemaConformance`-shaped parser) where the codec plan needs the raw `Schema`.

### 4.2 Failure mapping (revised)
Transport ⇒ `RegistryUnavailableException` (temporary). Content/compile ⇒ `RegistryContentException` (permanent, poison-cached **per (id, flavor)**, §1.8). Non-conformance ⇒ `Result.Problems` data, then `SchemaConformanceException` at the plugin (permanent, never cached). Resolution ambiguity ⇒ configure/startup failure, never a record-time path.

### 4.3 networknt mapping
As §1.4. `maxEvaluationSteps`/`maxEvaluationDepth` exist only in networknt 3.x (Jackson 3 build), unavailable here.

### 4.4 Artifacts are semi-trusted
The plugin maps `RuntimeException | StackOverflowError` from `parse()` to a permanent failure attributed to the step. The discriminating-power property is unchanged: a throwing artifact can block its own flavor, not the pipeline.

### 4.5 Avro parser: two passes, configurable as real configuration
The allocation-free walk exists so nothing downstream can allocate proportionally to attacker-declared counts. With the unified SPI there is no validate-only caller any more, but removing the walk would leave the materialising read unbounded; fusing the budget into a custom `DatumReader` is the follow-up that would pay for one pass. Until then, **both passes run by default**. The walk is configurable, because parser configuration is a real surface (§3): the shipped `AvroSchemaCompiler` binds its options at startup via `compilerOptions` in the named-service config — e.g. `{ avro-generic: { preflightWalk: false } }` — strictly: exactly the keys it knows (today `preflightWalk`, a boolean, default `true`), anything else (unknown key, wrong type, unparseable input, non-object `compilerOptions` entry) fails startup. The toggle is a deployment-time decision, **never a per-record one** (`ParseOptions` carries nothing about the walk), and the default is unconditionally on; with the walk off, the reader's own errors become `decode` problems, but the budget guarantee is silently lost for that deployment — so it exists for trusted, profiled deployments and is documented loudly as the OOM opt-out, next to the threat-model row that says so. The parser still exposes the construction-time `boolean preflightWalk` constructor parameter (§9.5) — that is the mechanism the compiler's bound options set; it is not itself configuration. Documented in the artifact javadoc, the module README, and the threat model as the OOM opt-out.

### 4.6 Why the record-scope enforcer dies instead of lingering
Two validation paths means every bound, locator, escape and failure mapping gets implemented (and drifts) twice. The unified path also reclaims ADR 0018's premise: there is nothing to benchmark against once validation is the ordinary payload stage — the Compare-and-keep behaviour is exactly `Chain` with other payload steps. The enforcer's deletion, the plugin's introduction, the config migration and the threat-model scope-widening all land in steps 6a and 6b together in release terms: both merge before the next release is cut (working agreement for #12 — see §9.8), so no intermediate **release** carries both. An intermediate commit on `main` carrying both is accepted (different plugin names; nothing forces migration; 6b follows 6a promptly).

### 4.7 README, threat-model and requirement updates per step (AGENTS.md)
- **Step 1:** `manipulation-spi/README.md` — extend FR-SPI-02/FR-SPI-05 evidence with the new types (no new requirement IDs; they'd cover behaviour this document does not own). `manipulation-spi` threat model: `Result`/`Problems` untrusted-content bounds noted; `SchemaConformanceException` messages carry **at most `MAX_PROBLEMS` bounded, control-escaped but unredacted payload-derived problem fragments** (property names, possibly personal data) into logs and `recordErrors` — bounded and escaped, not redacted; accepted and documented as such. `package-info.java` records that locators are opaque to the engine (RFC 6901 or `/`), never parsed and never used for control flow.
- **Step 2:** new `manipulation-schema-model/README.md`. Also: the `AGENTS.md` module list, the root README table, the parent POM `<modules>` and `dependencyManagement` (the reactor wiring lands in this same change so every step stays green). Threat model must cover (trusted: Proxy User; semi-trusted: third-party `SchemaCompiler` / `TreeType` / `PayloadParser` implementations on the classpath; untrusted: the registry and schema text it serves):
  - Semi-trusted compilers/artifacts and their unenforced obligations (no I/O, bounded compile, bounded result, never throw for non-conformance, strict option binding, thread-safe) — mitigations: startup log, duplicate-capability failure, token-uniqueness failure (§3), `ValidationProblem` bounds, defensive truncation, per-(id, flavor) poison isolation.
  - **Conformance fault typed as content failure** ⇒ poisoned *valid* id/flavor (`RegistryContentException` poison-caches; one non-conformant record would deny service to every valid record for that id for `negativeCacheTtl`) — mitigation: sibling exception type (`SchemaConformanceException`, never cached), acceptance-tested; the poison row covers only per-(id, flavor) compile faults.
  - **Token collision** across `TreeType` classes whose equality holds only within the class — mitigation: duplicate `name()` tokens among loaded compilers fail configuration naming both classes and code sources (§3).
  - **Compile-time resource exhaustion from hostile registry content** (untrusted input, unenforced obligations: exponential combinator blowup, recursive `$ref`, gigantic compiled artifact retained for the cache lifetime); amplified per loaded flavor (compile runs once per flavor per id) — **no mitigation** beyond executor isolation (never the assembly thread, NFR-PERF-02) and per-(id, flavor) cache isolation; obligations are contract, not enforcement; accepted, startup-logged. (Also verify while open: any bound on registry response size before the client's Jackson parse.)
  - **Peak allocation inside validators before truncation** — `MAX_PROBLEMS=10` bounds what is retained, not what networknt/Avro allocate transiently (networknt 2.x has no `maxEvaluationSteps`; the Avro materialising read is bounded only because the walk runs first) — **no mitigation** in the Jackson 2 build; fail-fast default (`maxProblems = 1`); residual accepted by the Proxy User.
  - **Peer-compiler shadowing**: a lone third-party compiler replaces the shipped one for its flavor (may resolve remote `$ref`s, ignore `avro.maxDeclaredItems`, rubber-stamp) — **accepted**, no technical enforcement; startup log + Proxy User classpath ownership; assisted by the duplicate-capability failure for the ambiguous case (§3). Note this **downgrades** the old "built-ins always win" guarantee; the README must say so, not restate the old one.
  - **Cross-registry id confusion**: two Confluent-family registries both mint `ContentId(7)` — `SchemaId` namespaces the id *kind*, not the registry *instance* — **no mitigation here**; cross-registry keying is the codec plan's (#34 rebased).
- **Step 3:** `manipulation-framing-confluent/README.md` rewritten to the slimmed scope; the already-false "Avro: per-call `GenericDatumReader`" threat-table row is corrected here (it has not landed ahead of this plan; line 51 of that README); FR-SR-07 becomes "schema types plug in as `SchemaCompiler` plugins keyed by (raw type, tree type), discovered by the proxy runtime; duplicates of identical capability fail startup". The threat-table row that read "built-ins win their raw type" is a **downgrade, not a like-for-like rewrite**: a lone third-party compiler now silently replaces the shipped behaviour for its flavor, detected only by the startup log (accepted risk, §3 — record it as such, with the duplicate-capability and token-uniqueness failures as the loud cases). The poison-cache row becomes per-(id, flavor) (improved blast radius — a flavor-scoped content failure no longer denies service to other flavors of the same id); the "Registry lies about the raw type" row keeps the case-insensitive raw-type matching but drops the built-ins-win clause; compile-at-fetch now runs **once per loaded flavor per id** (CPU amplification bounded by the flavor count; hostile-schema compile exhaustion — see step 2 — has **no mitigation**). NFR-SEC-01 evidence moves to format modules. The `SchemaRegistryClientFactory` javadoc/config example gains an optional `compilerOptions` block (keys = token, values = per-compiler option objects) documenting the strict-binding and fail-closed semantics.
- **Step 4:** `manipulation-format-json-jackson2/README.md`. Registry-served schemas become a new **untrusted** input, run inline on the calling thread when cached. New threat rows: regex backtracking via `pattern`/`patternProperties`: **no mitigation** yet (#35); combinator and recursive-`$ref` CPU: **no mitigation**; `uniqueItems`: hash-based, accepted; peak validator memory: `StreamReadConstraints` + fail-fast; residual accepted by the Proxy User; peak problem-list allocation before sort-then-truncate (networknt 2.x has no `maxEvaluationSteps`): **no mitigation**; fail-fast default bounds it at `maxProblems = 1`; residual accepted by the Proxy User; payload content in locators/messages: escaped and bounded (not redacted — see step 1); `StreamReadConstraints` pinned with no Proxy User knob until #20.
- **Step 5:** new `manipulation-format-avro-generic/README.md`; `AGENTS.md` list, root README table, parent POM `<modules>` and `dependencyManagement` (reactor wiring lands in this change). The README lists "pre-flight walk, item budget, two-pass cost" as *architecture*, and carries a threat model, not a feature list. Required threat rows (trusted: Proxy User; semi-trusted: the compiler artifact and any third-party `AvroSchemaCompiler` replacement; untrusted: registry responses and the payload bytes):
  - **Attacker-declared repetition counts vs heap** — mitigation: allocation-free `BinaryDecoder` walk bounded by `avro.maxDeclaredItems` (default 1 000 000; `0` disables) and `MAX_AVRO_DEPTH` (1024) runs *before* any materialising allocation; walk discards values, allocates nothing proportional to declared counts.
  - **The walk-off toggle** (`compilerOptions.avro-generic.preflightWalk: false`, §4.5 — explicit, deployment-time configuration): with it off the budget guarantee is silently lost **for that deployment** and the reader's own errors merely become `decode` problems — mitigation: default unconditionally on; never a per-record option; strict binding (unknown keys/types fail startup); documented loudly as an OOM opt-out not to combine with untrusted traffic.
  - **`avro.maxDeclaredItems: 0` disables the bound entirely** — accepted (Proxy User's explicit choice); config key check against loaded compilers (§1.9) prevents the silent no-op case.
  - **Hostile compiled schema, compile-time cost** (deep nesting, huge unions/branches) — **no mitigation**; executor isolation only (see step 2); obligations are contract, not enforcement.
  - **Deep nesting → `StackOverflowError`** in walk or read — mitigated at the call site: mapped to a permanent, step-attributed failure (§4.4); never crashes the pipeline.
  - **Two-pass cost** (walk + materialising read on every payload) — accepted availability trade (CPU per validated record roughly doubles); fused single-pass `DatumReader` is a filed follow-up.
  - **Locators stay `/`** — no payload-derived content in locators today; the path-tracking-locator follow-up must re-do the payload-content analysis (escaping/bounds) when it lands.
  - **Trailing garbage / non-exhaustive decode** — rejected (`trailing-garbage` problem); partial conformance never passes.
- **Step 6a:** `manipulation-schema-registry/README.md` gains the plugin section for `SchemaRegistryValidate` (the README rewrite completes in 6b, once the enforcer is gone): `formatLimits` plumbing and its configure-time key check, `SchemaConformanceException`, FR-SR-01 reworded to "conforms per the raw type's compiled `PayloadParser`". Threat model updated with these rows: payload plugin; returns input reference-identical on success (no copy, no re-encode, no framing risk); failure path carries the bounded, escaped list; **`SchemaConformanceException` is never typed as `RegistryContentException`** so one non-conformant record cannot poison a valid id/flavor (acceptance-tested; the poison row covers compile faults only); **scope widening** — any raw type whose compiled artifact is a `PayloadParser` is enforced, and enforcement is only as strict as the installed, semi-trusted parser (accepted; the Proxy User owns the classpath); **`treeType` ambiguity** fails startup naming the candidate classes (global rule, §1.9; unique tokens enforced at resolution, §3). The `onAbsentMember: fail` story is rewritten in the migration note: the policy is re-expressible via `ApplyTo`'s own `onAbsentMember: fail` wrapped around the nested validator (an `ApplyTo` step failing the record for an absent value, attributed to that step) — and silently lost for any deployment that does not re-express it (flagged in #12 and the user guide).
- **Step 6b** additionally rewrites the docs that reference the deleted plugin, and the demo and ITs, and removes it: `docs/_modules/ref-plugin-schema-registry-enforce.adoc` → `ref-plugin-schema-registry-validate.adoc` (config table, failure table, examples in the real `ApplyTo` grammar); the referencing pages swept as well — `ref-member-targets.adoc`, `ref-startup-validation.adoc`, `ref-member-targets-config.adoc`, `ref-complete-examples.adoc`, `con-named-services.adoc`, `con-fail-closed.adoc`, `proc-installing.adoc` (plugin name in the install table), and any `proxy-user-reference.adoc` example hits; `manipulation-sdk/README.md` (FR-SR-01 row) and `manipulation-it/README.md`; `demo/schema-registry-enforce/` renamed to `demo/schema-registry-validate/` (git mv) and rewritten (`proxy-config.yaml` in the real `ApplyTo` grammar, README including its FR rows); `manipulation-it/SchemaRegistryEnforceIT.java` adapted to the new plugin (class renamed accordingly), keeping test parity (tombstone case now `onAbsentMember: fail` on the wrapping `ApplyTo`); module README rewritten for the payload plugin; the service-registration test updated. Verification: `grep -ri "SchemaRegistryEnforce" --exclude-dir=target` returns only intentional historical mentions (release notes / migration notes).
- **Step 7:** `docs/` module lists (`_modules/proc-installing.adoc`, `_modules/proc-codec-using-plugin.adoc`, `plugin-developer-guide.adoc` — new "registry-compiled parsers" section); `docs/spi-compatibility.adoc` (the step-1 additions recorded as pre-freeze additions); the `#12` release-notes body updated with §6's addenda. (Reactor wiring already landed in steps 2 and 5 — that is deliberate, so each step stays green.)

---

## 5. Sequencing

Each step must be green (`mvn verify`, including `manipulation-it` where touched). Steps 1→2 are ordered; steps 4 and 5 are independent of each other; step 6a needs 4 and 5; step 6b needs 6a; step 7 needs 6b; step 8 needs everything. **Steps 3+ are blocked until #33 merges** (issue #33; no plan file). Each step lands its reactor wiring in its own change (steps 2 and 5 add their modules to the parent POM), so no step leaves the build red. Per-step implementation notes — files, signatures, tests, README/docs obligations — are in §9; acceptance criteria mapped per step are in §7.

1. `feat(spi): payload validation vocabulary — PayloadParser, Result, ValidationProblem, ParseOptions, SchemaConformanceException`. Additions only to `manipulation-spi`; bounds, escaping, `Result.Problems` self-truncation, `Value` null-rejection; package-info and READMEs updated in the same change. §9.1.
2. `feat(schema-model): introduce manipulation-schema-model`. New unfrozen module (added to the reactor and `dependencyManagement` here): `SchemaId`, `TreeType` (+ built-in values), `SchemaEntry` (flavor map; `compiledAs(Class, TreeType)`), `SchemaCompilers` (code-source diagnostics), exceptions, and tests. §9.2.
3. `refactor(framing-confluent)!: move registry model to manipulation-schema-model`. Relocations, `ContentId` at the seam, client takes `SchemaCompilers`, per-flavor eager compile at fetch, per-(id, flavor) poison cache, public `compilers()` accessor; `SchemaRegistryClientFactory` discovers compilers through the #33 context and logs the map; drop avro/networknt. Blocked by #33. The `!` is because `SchemaEntry`'s key/lookup changes and `SchemaCompilers` is not binary-compatible with its previous (never-released) shape. §9.3.
4. `feat(format-json-jackson2): JSON schema compiler + PayloadParser artifact`, including `StreamReadConstraints` (pinned values, restated), fail-fast default path, shared strict mapper with the codec. §9.4.
5. `feat(format-avro-generic): new module with compiler + PayloadParser artifact` (pre-flight walk; item budget; `MAX_AVRO_DEPTH`; trailing-garbage rule). New reactor module (added to the POM here). This unblocks the `2026-12-avro-codecs.md` companion plan (not yet written). §9.5.
6a. `feat(schema-registry-validate): payload-scope validation plugin`. Configure-time `ParseOptions` + `formatLimits` key check, framing read inline, `SchemaConformanceException` mapping, reference-identical pass, `treeType` selection and the global ambiguity failure, `client.compilers()` accessor usage. Old enforcer untouched; module README + threat model gain the plugin section. §9.6.
6b. `refactor(schema-registry)!: delete record-scope SchemaRegistryEnforce`. Deletion + full sweep: demo renamed to `demo/schema-registry-validate/`, `SchemaRegistryEnforceIT` adapted, referencing docs pages rewritten, `manipulation-sdk`/`manipulation-it` READMEs, user-guide migration snippet (with the `ApplyTo`-wrapped `onAbsentMember: fail` re-expression). §9.7.
7. `chore(docs)`: module lists, compatibility notes (SPI additions), `#12` release-notes body updated with §6 addenda. §9.8.
8. Final PR: a new ADR (**"Payload-scope schema validation supersedes …"**) covering: validation as a payload pipeline stage; the unified `PayloadParser`/`Result` contract in the SPI; token-keyed `(rawType, TreeType)` compiler resolution (duplicates = identical capability); the deletion of the record-scope enforcer. Adds `Status: Superseded by` to ADR 0018 (§1.9), ADR 0014 (in part: flavour coexistence per token) and ADR 0016 (in part: duplicates, format-before-consumer). Adds the ADR index line; deletes this plan. §9.9.
9. File follow-ups: the framing⇄registry config-time check; the Avro path-tracking locator; the fused single-pass budgeted `DatumReader`; tree-reuse in the validation plugin via a held codec; validation benchmark as a non-gating follow-up; metrics codes (feeds #21); canonical cross-registry format naming (rebase of #34). Already filed: #33, #34 (rebased), #35.

---

## 6. Release-notes (#12) addenda

- New unfrozen modules `manipulation-schema-model` and `manipulation-format-avro-generic`.
- **SPI additions (manipulation-spi):** `spi.payload.PayloadParser`, `spi.payload.Result` (sealed: `Value` / `Problems`), `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`; **new SPI exception** `spi.error.SchemaConformanceException` (permanent). No existing type changed.
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException` and `SchemaCompiler` carry `SchemaId` and `TreeType`.
- **Breaking (plugin replacement):** `SchemaRegistryEnforce` (record scope) is **removed**. Validation is `SchemaRegistryValidate` (payload scope), configured inside an `ApplyTo` step targeting one member (`recordKey` or `recordValue`; two blocks for both). `recordMembers` and `onAbsentMember` no longer exist as plugin config (targeting lives in `ApplyTo`; absent members are skipped by the pipeline). `avroMaxDecodedItems` unchanged in meaning and default. Migration example in the user guide. **Migration hazard, called out explicitly:** deployments that used `onAbsentMember: fail` to fail tombstoned members lose that fail-closed policy with **no configuration error**. The policy **is** re-expressible — wrap the nested `SchemaRegistryValidate` in an `ApplyTo` with `onAbsentMember: fail` (the record is failed, attributed to the `ApplyTo` step, before the nested step runs) — and the migration example must show it; deployments that do not re-express it silently lose the tombstone control.
- Compilers are Kroxylicious plugins (`@Plugin`), discovered by the proxy runtime. Duplicates of identical (raw type, tree type) capability **fail startup**; different ecosystems co-exist; the resolved map is logged. **Token names are unique across loaded compilers**: two compilers reporting the same `TreeType.name()` from different classes fail startup naming both classes and code sources. A **lone third-party compiler replaces the shipped one** for its flavor without error (startup-logged only) — the previous "built-ins always win" behaviour is removed.
- **New service config (additive):** `SchemaRegistryClientFactory` gains an optional `compilerOptions` map keyed by compiler token (`{ avro-generic: { preflightWalk: false } }`), bound once at startup by each compiler, strictly — unknown keys, wrong types or a configured token matching no loaded compiler all fail startup. Ships with one known option today: `avro-generic.preflightWalk` (boolean, default `true`; the Avro pre-flight walk opt-out — trusted, profiled deployments only). Configs without `compilerOptions` are unchanged.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`; co-install the format modules.
- Explicit `avroMaxDecodedItems` without an Avro compiler that honours it fails configuration.
- Any raw type whose compiled artifact is a `PayloadParser` is enforced; strictness is the installed parser's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded and control-character-escaped). By default one problem is reported per member (at most 10). The member fails with `SchemaConformanceException` (permanent; not a `RegistryContentException`).
- `ValidationProblem.code` is not a metrics label.

---

## 7. Acceptance criteria and explicitly not doing

Acceptance (each a test; grouped by the step that owns it):

**Step 1 — SPI vocabulary** (unit tests in `manipulation-spi`)
- `Result.Problems` truncates to `MAX_PROBLEMS` and rejects an empty problem list; `Value` rejects a null root; `ValidationProblem` truncates `code`/`locator`/`message` (code→64, locator→256, message→512, the trailing `…` counted within the bound) and escapes U+0000–U+001F and U+007F as `\uXXXX` in all three fields; `ParseOptions` clamps `maxProblems` to `1..10` and rejects negative `formatLimits` values; `formatLimits` is defensive-copied and unmodifiable.
- `SchemaConformanceException` carries the capped problem list (`problems()`), its message is the `; `-joined `code at locator: message` fragments, hard-capped (1024 chars); it is a `PermanentTransformException` and **not** a `RegistryContentException`.

**Step 2 — `manipulation-schema-model`** (unit tests in the new module)
- two compilers for the same raw type but different `TreeType`s both load and both resolve; a duplicate `(rawType, token)` pair ⇒ `SchemaCompilers.of(...)` throws naming both classes and their code sources; two compilers reporting the same `TreeType.name()` from different classes ⇒ configuration failure naming both classes and code sources; a de-duplicated compiler (reported under both simple and fully-qualified name) is used once; `compiledAs` on an absent flavor and on a wrong artifact class ⇒ `RegistryContentException` naming the raw type (and the loaded tokens for absent flavor); a failed-flavor outcome recorded in the entry ⇒ `compiledAs` throws naming the flavor; empty flavor map ⇒ permanent failure at the call site.

**Step 3 — `manipulation-framing-confluent`** (unit tests; `manipulation-it` untouched this step)
- the factory finds compilers only through the initialisation context (a fake context supplying a compiler is used; nothing else is — no private `ServiceLoader` on the path); a compiler reported under both simple and fully-qualified name is used once;
- the client logs the resolved map at startup (raw type → token → class → code source; assert on a captured logger or documented seam);
- fetch compiles once per loaded flavor; a failed flavor poisons only its own `(id, flavor)` key for `negativeCacheTtl`; the other flavor of the same id is served normally; poison expiry recompiles once; an id with no loaded compiler caches an empty-flavor entry (no refetch); transport failures are never cached; 404 handling and `negativeCacheTtl` semantics unchanged from `main`-line behaviour.
- (wiring) SL files in the framing module are gone; `BombCompiler` is gone; resolution tests pass compilers explicitly.
- `compilerOptions` plumbing: a key matching no loaded compiler ⇒ startup failure naming the stray key and the loaded tokens; a compiler whose `configure` throws (unknown key / wrong type / bad JSON) ⇒ startup failure naming the token and the cause; configured options reach the compiler (a fake compiler captures the JSON it receives); `configure(null)` is passed when nothing is configured; the startup log reports bound option keys (never values).

**Step 4 — `manipulation-format-json-jackson2`** (unit tests)
- payload parsing rejects trailing tokens, duplicate keys, non-UTF-8 input, and input deeper than the pinned `StreamReadConstraints`; single leading BOM tolerated; `USE_BIG_DECIMAL_FOR_FLOATS` semantics preserved; `$schema`-less documents default to 2020-12; unrecognised `$schema` ⇒ permanent content failure at compile time;
- validation problems carry `(code, RFC 6901 locator, message)`; the list is sorted by `(locator, code)` and truncated to `maxProblems`; `maxProblems == 1` uses the fail-fast compiled schema; `maxProblems > 1` re-wraps per call via `JsonSchema.withConfig(… failFast(false))`; a parse failure surfaces as `ValidationProblem("parse", "/", …)`.

**Step 5 — `manipulation-format-avro-generic`** (unit tests)
- a bomb payload declaring more array/map elements than `avro.maxDeclaredItems` fails the walk before any materialising allocation; `0` disables the bound; nesting deeper than `MAX_AVRO_DEPTH` fails; bytes after the value ⇒ `trailing-garbage` problem; a payload `decode` failure ⇒ `("decode", "/", …)` problem; a conforming payload returns `Value` holding a `GenericRecord`.
- option binding: `configure("{\"preflightWalk\": false}")` builds an artifact whose walk is off (observable via the package-private `preflightWalk()` accessor; a with-walk-off payload whose reader errors surface as `decode` problems); unknown keys and wrong types ⇒ exception; `configure("{}")` and `configure(null)` yield the default (walk on); `formatLimitKeys()` is unchanged by options.

**Step 6a — `manipulation-schema-registry`** (unit tests through the plugin API)
- unsupported raw type ⇒ permanent failure naming it;
- `avroMaxDecodedItems` reaches the item budget (plugin-level bomb payload with a low bound); explicit `avroMaxDecodedItems` with no compiler declaring the key ⇒ configuration failure naming loaded compilers and their declared keys;
- a `treeType` naming no loaded token ⇒ configuration failure listing supported names; **absent `treeType` with more than one compiler for any raw type ⇒ startup failure naming the raw type(s) and candidate classes**;
- a throwing third-party `parse()` ⇒ attributed permanent failure (`SchemaConformanceException` with a single `artifact-error` problem); a conforming member is returned reference-identical (zero marshalling — identity assertion on `Payload`); a non-conforming member fails with `SchemaConformanceException` carrying the capped list; a member that is not Confluent-framed ⇒ permanent failure naming the framing expectation; `key` and `value` validated independently through separate `ApplyTo` blocks.

**Step 6b — deletion and sweep** (repo-level checks)
- `grep -ri "SchemaRegistryEnforce" --exclude-dir=target` returns no live references (only intentional historical/migration mentions); `ServiceRegistrationTest` lists no record-scope enforcer; demo renamed and rewritten; `SchemaRegistryEnforceIT` (as `SchemaRegistryValidateIT`) green; `mvn verify` green.

**Step 7 — docs/compat**
- `mvn verify` (docs module builds) green; `docs/spi-compatibility.adoc` records the step-1 additions as pre-freeze additions; `#12` body carries §6's addenda.

Not doing:
- No codecs (`2026-12-avro-codecs.md`); no fused single-pass budgeted `DatumReader` (follow-up).
- No `manipulation-framing-glue` / `-apicurio-v2`.
- No canonical format naming across registries (#34, rebased).
- No RE2J (#35). No configurable `StreamReadConstraints` (#20).
- Conformance bounds are startup-time configuration (`compilerOptions` in the named-service config, §3); `ParseOptions` carries per-record knobs (`maxProblems`, `formatLimits`) and nothing else; there is no per-record parser configuration.
- No config-time framing⇄registry check.
- No verbosity knobs (default stays `maxProblems = 1`).
- No `PayloadCodec` convergence onto `Result` (codecs keep their existing failure channel; possible future step, recorded here so it's a decision, not an oversight).
- No lazily compiled flavor artifacts — fetch compiles all loaded flavors (§1.8).
- No additions to `spi.payload` beyond this plan's list; no deletions or reinterpretations of any existing SPI type.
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
20. `SchemaConformance` is not introduced. The artifact **is** the head parse operation: `spi.payload.PayloadParser<T>.parse(ByteBuffer, ParseOptions) → Result<T>`, `Result` sealed over `Value<T>(T root)` and `Problems(List<ValidationProblem>)`. The reference to `Class<T>` at the boundary is erased; the token is what correlates caller and artifact.
21. "Parse, don't validate" is uniform: a parse failure and a conformance failure travel the same channel (`Problems`). `parse` is the method name; validation is the expected side-effect. The same vocabulary serves the registry artifacts and the payload plugin. The problem vocabulary and `ParseOptions` move into `spi.payload`; `SchemaConformanceException` lands in `spi.error` as a permanent, sibling-of-content-failures type carrying the capped list.
22. The SPI changes are additive and made by explicit owner decision (the earlier "no edits under `spi.*`" constraint is lifted). `PayloadCodec` converges onto `Result` is considered and explicitly **not** done — it would reopen the codec failure-categorisation work for no requirement yet.
23. The record-scope `SchemaRegistryEnforce` is **deleted** in favour of the payload-scope `SchemaRegistryValidate` inside an `ApplyTo` block. This removes the validate-only code path that forced the allocation-free-walk dilemma, reclaims ADR 0018's benchmark premise, and halves every rule implementation. ADR 0018 is superseded in step 8 (owner decision); the gate is waived; benchmarks continue as a non-gating follow-up.
24. The Avro parser runs the allocation-free walk first (bounded, discard-only), then the materialising read; the walk is construction-time-configurable within the parser, on by default ("configurable" never means "optionally bounded"). The double-decode cost is accepted deliberately; a fused single-pass budgeted `DatumReader` is a follow-up.
25. Fetch-time eager compilation is kept, now once per loaded flavor for the raw type (single-flavor deployments pay exactly what they pay today); compilation never happens on a record thread. Negative/poison cache keys on `(schemaId, TreeType)`.
26. Every subsequent payload stage after the parser is the existing `PayloadTransform`; the carried `Value` tree is the very tree handed to `Payload.tree(...)` — the `Result` vocabulary is the shared result tree of the head operation, and the existing `Chain`/zero-marshalling memoisation is untouched.
27. Renames are contained: plan title updated; no module renames; plugin name is `SchemaRegistryValidate` (changeable at step 6a if a better name emerges, recorded in #12 either way).

Threat-model follow-up review (2026-12-17, against the module READMEs):

28. **Token uniqueness is enforced separately from capability uniqueness.** Two loaded compilers reporting the same `TreeType.name()` from different classes fail configuration naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing candidates. The loud-failure guarantee holds for the string-matching path, not just for value equality (§1.2, §1.9, §3; acceptance-tested).
29. **New threat rows are specified per module in §4.7**, replacing sketches: schema-model gains conformance-vs-content poison isolation, token collision, compile-time resource exhaustion (no mitigation; executor isolation only; per-flavor compile amplification), peak pre-truncation validator allocation (no mitigation in networknt 2.x), peer-compiler shadowing (accepted risk, downgraded "built-ins win"), and cross-registry `ContentId` confusion (no mitigation here; codec plan's). The avro-generic README is a threat model, not a feature list (walk-off toggle as the OOM opt-out; `0` disables the item budget; `StackOverflowError` mapped at the call site; two-pass cost accepted). The SPI README records that `SchemaConformanceException` messages carry bounded, escaped, **unredacted** payload-derived fragments.
30. **"Built-ins always win" is removed, not reworded.** The lone-third-party-compiler replacement is accepted (startup-logged only, classpath owned by the Proxy User); the framing-confluent threat table must carry the downgrade instead of the old guarantee (step 3).
31. **`onAbsentMember: fail` disappears silently** on upgrade (payload steps are never invoked for absent members) — a fail-closed tombstone policy is lost with no configuration error. Re-expressible via `ApplyTo`'s own `onAbsentMember: fail` wrapping the validator (§1.9, elaboration pass); flagged as a migration hazard in #12 and the user guide (§1.9, §4.7 steps 6a/6b, §6).

Elaboration pass (2026-12-17, per-phase-session readiness) — errors found and corrections made:

32. The §1.9 `ApplyTo` example showed a non-existent grammar (`targets:`/`steps:`). Corrected to the real one: `recordMember:` + `onAbsentMember:` + single `via:`; one member per block; validating key and value means two blocks. All examples and the user guide use this grammar.
33. #33 is referenced as the issue; there is no #33 plan file. Steps 1–2 are not blocked on it; step 3 onwards are.
34. The Avro walk-off toggle is a **construction-time constructor parameter of the parser** (`AvroGenericPayloadParser(Schema, boolean preflightWalk)`); the shipped compiler always passes `true` and the shipped plugin config is `Void` — no Proxy User surface disables the walk; tests and direct module consumers may. Resolves the §1.5/§4.5/§7 contradiction ("a Proxy User may disable it" vs a `Void`-configured plugin).
35. Configure-time checks read resolution results through a **new public accessor**: `SchemaRegistryClient.compilers()` exposing the factory-built `SchemaCompilers`, whose query API (`knownTokens()`, `tokensFor(String)`, `declaresFormatLimitKey(String)`, `formatLimitKeys()`, `byRawType()`) serves the `treeType` check, the global ambiguity failure and the `avroMaxDecodedItems` key check — no plugin performs discovery of its own. `SchemaCompilers.of(Collection)` throws `IllegalArgumentException` with the full diagnostic (schema-model stays Kroxylicious-free); boundary callers wrap into `PluginConfigurationException`.
36. **Absent `treeType` fails startup globally** when any raw type has more than one loaded compiler — naming the raw type(s), candidate classes and code sources, and instructing the Proxy User to set `treeType`. Chosen over a fetch-time failure: ambiguity is discovered at startup, not on a record. Accepted, documented, and covered by acceptance tests (§7, step 6a).
37. JSON `failFast` is fixed on the **compile-time** `SchemaValidatorsConfig` (base artifact compiled with `failFast(true)`; validators read the flag at evaluation time from the context config, so it cannot switch per call): the default `maxProblems == 1` path validates directly against that schema; `maxProblems > 1` re-wraps **per call** via `JsonSchema.withConfig(cfg with failFast(false))` — allocation paid only in verbose mode. Problems are sorted by `(locator, code)` and truncated to `maxProblems`. `rfc6901(JsonNodePath)` maps networknt paths to RFC 6901 pointers (`~`→`~0`, `/`→`~1`; integer segments unescaped; the `JsonNodePath` segment API makes this exact — `toString()` output is not parsed).
38. Two-tier caching pinned: positive entries in the id-keyed LRU (no TTL, as today) and a **separate TTL'd poison cache keyed `(schemaId, TreeType)`** (`negativeCacheTtl`, counting toward `maxCacheEntries`, consulted before compiling each flavor). Failures are also recorded (message only, never the `Throwable`) in the entry so `compiledAs` fails closed per flavor. 404s stay id-keyed; transport failures never cached; empty-flavor ids cached without TTL like any positive entry. (Refines decision 25 and §1.8/§4.2.)
39. Reactor wiring for new modules lands in the change that creates them (steps 2 and 5 — parent POM `<modules>` + `dependencyManagement` + properties); step 7 keeps docs, `spi-compatibility.adoc` and the `#12` release-notes body. Without this, "each step must be green" is unachievable and delivered modules would never be built by CI.
40. Step 6 is split into **6a** (plugin, unit tests, module README + threat model) and **6b** (enforcer deletion; demo renamed to `demo/schema-registry-validate/`; `SchemaRegistryEnforceIT` adapted; every referencing docs page; SDK/IT READMEs) — the deletion's blast radius exceeds one session.
41. §7's acceptance criteria are regrouped per owning step; each step's gate is `mvn verify` green plus its mapped tests.

---

## 9. Implementation notes (per step)

Each subsection is written to be loaded as the only plan context for its phase session, together with §1 (end-state shape), §7 (its acceptance tests) and the module(s) it touches. Where a choice is left to the session, it is marked **(session)** and the acceptable range is stated.

### 9.1 Step 1 — SPI vocabulary (`manipulation-spi`)

**Goal:** the new `spi.payload`/`spi.error` types, additive only.

**Files to create** (all with license header + spotbugs nullness defaults; `package-info.java` for `spi.payload` extended, `spi.error` unchanged):

- `spi/payload/PayloadParser.java` — `@FunctionalInterface`; Javadoc from §1.7 verbatim, plus:
  ```java
  Result<T> parse(ByteBuffer buffer, ParseOptions options);
  ```
  The buffer is read from its current position to its limit exactly once; the callee never modifies the caller's buffer object beyond consuming positions (it may take `duplicate()` slices). Thread-safety and never-throw-for-nonconformance are contract, restated from §1.7.
- `spi/payload/Result.java` — `sealed interface Result<T> permits Result.Value, Result.Problems`; nested `record Value<T>(T root)` with `requireNonNull(root)`; nested `record Problems<T>(List<ValidationProblem> problems)` — compact constructor: reject empty list, `List.copyOf`, subList-truncate to `ParseOptions.MAX_PROBLEMS`. Javadoc: "a full list may mean more exist"; nothing else about ranking.
- `spi/payload/ValidationProblem.java` — `record ValidationProblem(String code, String locator, String message)`; compact constructor:
  - reject null arguments (`NullPointerException`);
  - truncate `code` → 64, `locator` → 256, `message` → 512 **including** the trailing `…` when truncated (i.e. result length ≤ bound);
  - escape U+0000–U+001F and U+007F as lowercase `\uXXXX` in **all three** fields (locators carry property names).
- `spi/payload/ParseOptions.java` — `record ParseOptions(int maxProblems, Map<String, Long> formatLimits)`; `public static final int MAX_PROBLEMS = 10;` `public static final ParseOptions DEFAULT = new ParseOptions(1, Map.of());` compact constructor: `maxProblems` clamped to `1..MAX_PROBLEMS` (values above 10 silently clamp); `formatLimits` defensive-copied into an unmodifiable map; a negative value anywhere ⇒ `IllegalArgumentException` naming the key; `0` is legal (means "bound disabled" per artifact semantics).
- `spi/error/SchemaConformanceException.java` — `public final class SchemaConformanceException extends PermanentTransformException`. Fields: `private final List<ValidationProblem> problems` (defensive copy, truncated to `MAX_PROBLEMS`). `public List<ValidationProblem> problems()`. Message: `problems.stream().map(p -> p.code() + " at " + p.locator() + ": " + p.message()).collect(joining("; "))`, hard-capped at 1024 chars (truncate + `…`); passing a list longer than `MAX_PROBLEMS` truncates silently. Constructors: `SchemaConformanceException(List<ValidationProblem>)`. Javadoc carries the not-a-registry-content-failure sentence from §1.7.

**Tests** — per §7 step 1, plus: escaping covers CR, LF, TAB and U+007F; truncation leaves `…` as the last char; `problems()` is unmodifiable; the joined message cap.

**Docs** — `manipulation-spi/README.md`: extend FR-SPI-02/FR-SPI-05 rows with the new types (no new requirement IDs); threat-model rows per §4.7 step 1. `package-info.java` records: locators are opaque to the engine (RFC 6901 or `/`), never parsed, never used for control flow; `ValidationProblem` bounds/escapes its own fields; messages are **bounded, escaped, unredacted** — property names (possibly personal data) may appear; log pipelines must not assume redaction.

**Green gate:** `mvn verify -pl manipulation-spi`; no API-compatibility tool mentioned (gate is disabled pre-freeze).

### 9.2 Step 2 — `manipulation-schema-model` (new module)

**Goal:** the below-framing, above-format schema model. No framings, no HTTP, no Jackson/Avro/networknt references, no tree-class references.

**Module wiring (this change, not step 7):** `manipulation-schema-model` added to the parent POM `<modules>` and to `dependencyManagement` (so future consumers import its version); Java/package layout mirrors siblings; `manipulation-spi` dependency (compile) for the exception base types; `io.kroxylicious:kroxylicious-api` **provided** for `@Plugin` (same artifact manipulation-spi uses); no other external deps.

**Files** (package `io.github.tombentley.kroxylicious.manipulation.schema.model`):

- `SchemaId.java` — `public interface SchemaId { String describe(); }` Javadoc contract: implementations are immutable value types (records) with value equality holding across JVMs; `describe()` is for logs/messages ("namespace:value", e.g. `confluent-content-id:123`); never used for control flow.
- Built-ins live beside the interface in this module (decision 19):
  - `ContentId`? **No** — Confluent ids are Confluent-family; they live in the framing module (§1.3/§2). This module ships none of the family records.
  - `TreeType.java` — `public interface TreeType { String name(); String describe(); }` Javadoc: value equality is the contract; `name()` is a stable lower-case token, matched by string in configs/logs; `describe()` for logs; tokens must be unique across loaded compilers (resolution fails otherwise, §3).
  - Scalar ecosystems as top-level final classes with a `private` ctor and a `public static final` singleton (e.g. `public static final Jackson2 INSTANCE`); likewise `Jackson3`, `AvroGeneric`, `ProtobufDynamic`. Parametric ecosystems: `public record AvroSpecific(String fingerprint) implements TreeType` and `public record ProtobufCompiled(String descriptorId) implements TreeType`. Pin `name()`: `AvroSpecific.name()` → `"avro-specific"` and `ProtobufCompiled.name()` → `"protobuf-compiled"` — the token names the **ecosystem**, never the schema instance (`describe()` carries the fingerprint for logs). These ecosystems are not config-selectable (§1.2), so two same-token parametric instances can never be disambiguated wrongly on a config path; a third party that makes such a type config-selectable is guarded by resolution's token-uniqueness failure (§3).
- `SchemaCompiler.java` — `public interface SchemaCompiler { String rawSchemaType(); TreeType treeType(); Object compile(SchemaId key, String schemaText); default Set<String> formatLimitKeys() { return Set.of(); } default void configure(String optionsJson) { } }` — **not** annotated at this layer (the annotation stays an implementation concern of the file that declares the plugin class, i.e. the compiler implementations ship their own `@Plugin`). **Pinned failure contract** (Javadoc, enforced by the client): compilers throw `RegistryContentException` (permanent) for uncompilable content; `RuntimeException`/`StackOverflowError` from a compiler are caught at the fetch seam and recorded as that flavor's failed outcome for `negativeCacheTtl`; checked exceptions are impossible by signature; bounded compile and never-throw-for-nonconformance are obligations (restated from §3), not enforced. **`configure(String optionsJson)` lifecycle** (Javadoc): called exactly once at startup, before any `compile`, with the compiler's `compilerOptions` subtree serialized to compact JSON — or `null` when no options are configured for that token. The default implementation enforces the empty case for compilers that declare no options and must not be bypassed silently: it accepts `null` and the empty object (`{"}` modulo whitespace) and throws `IllegalArgumentException("<compiler class> declares no options: " + optionsJson)` on anything else. Compilers that declare options override `configure` and bind them strictly: unknown keys, wrong types, unparseable input ⇒ exception naming the token (the factory wraps into `PluginConfigurationException` naming the token and the cause). After `configure` returns, options are immutable. Compilers store options as plain fields set in `configure`; `schema-model` itself stays Jackson-free (options cross the module boundary as a `String`).
- `SchemaEntry.java` — `public final class SchemaEntry`; public factories `compiled(SchemaId, String rawSchemaType, Map<TreeType, Object> artifacts)` (defensive unmodifiable copy) and no public "unsupported" factory — absence of flavors **is** the unsupported case (empty map). `schemaId()`, `rawSchemaType()` (verbatim), `flavors()` (unmodifiable set). `compiledAs(Class<T> artifactType, TreeType flavor)`: throws `RegistryContentException` — absent flavor ⇒ message names raw type, requested token, loaded tokens; failed flavor ⇒ names the flavor and the recorded failure *message* (the `Throwable` is not exposed); wrong artifact class ⇒ same shape naming the expected class and the artifact's class. Never returns null.
- `SchemaCompilers.java` — `public final class SchemaCompilers`; **static** `public static SchemaCompilers of(Collection<SchemaCompiler> compilers)`: de-dup by `Class` (runtime reports simple and FQN names of each class); build the ci-rawType → token → compiler map; **duplicate (rawType, token)** or **duplicate token across classes** ⇒ `IllegalArgumentException` listing both classes and their code sources (via `protectionDomain.codeSource.location`, falling back to `"unknown"`). Query API: `Optional<SchemaCompiler> resolve(String rawSchemaType, TreeType flavor)`; `Set<TreeType> tokensFor(String rawSchemaType)`; `Set<String> knownTokens()`; `boolean declaresFormatLimitKey(String key)`; `Set<String> formatLimitKeys()`; `Map<String, Set<TreeType>> byRawType()` (ci-insensitive keys; for the startup log). Immutable; thread-safe.
- `exception/RegistryContentException.java`, `exception/RegistryUnavailableException.java` — moved unchanged (still extend the SPI base types from `manipulation-spi`); `exception/SchemaResolvingException.java`, `exception/SchemaNotFoundException.java` — moved with `SchemaId` in place of `int schemaId` (typed accessor `schemaId()`; messages interpolate `SchemaId.describe()`). Package `…schema.model.exception`; `package-info.java` re-anchored.

**Tests** — per §7 step 2, plus: `of()` code-source message contents on duplicates; case-insensitive raw type matching; `flavors()` unmodifiability; exception `schemaId()` carries the typed id.

**Docs** — module README (skeleton per AGENTS.md; threat model per §4.7 step 2, explicitly **stating the removal of "built-ins always win"**); `AGENTS.md` module list; root README table; parent POM wiring (above); module is unfrozen, published with the project version, **not a plugin** (§1.2) — say so in the README's Public API section: "not an API at all" for the module index? No: the package contains the `SchemaCompiler` extension point — treat the module as *unfrozen, covered by the SPI-compatibility policy only from its freezing release*; say exactly that.

**Green gate:** `mvn verify` from the repo root (new module must build everywhere; no consumers yet — keep it dependency-light).

### 9.3 Step 3 — `manipulation-framing-confluent` refactor (**blocked by #33**)

**Precondition:** #33 merged (verify `ServiceFactory.create(C, context)` exists on `main`; if not, stop and file the #33 session first).

**Moves/deletions:** `registry/SchemaCompiler.java`, `registry/SchemaEntry.java`, `registry/AvroSchemaCompiler.java`, `registry/JsonSchemaCompiler.java`, `validate/SchemaValidation.java` (and its package), `registry/exception/*` → `manipulation-schema-model` (per §2 table). `framing/ConfluentFraming.java` stays. `META-INF/services` files in the framing module are deleted; test SL (`BombCompiler`) is deleted; `package-info.java` files move/re-anchor.

**New/changed types:**

- `ContentId` (**new**): `public record ContentId(int value) implements SchemaId` in the framing module (`framing` package, next to `ConfluentFraming`); `describe()` → `"confluent-content-id:" + value`. Minted **only** at the fetch seam (`schemaForIdAsync`), never per record.
- `SchemaRegistryClient` changes:
  - constructor gains `SchemaCompilers compilers` (last parameter; the factory passes the resolved set); the factory-built instance is retained and exposed via `public SchemaCompilers compilers()` (§3 — the plugin's configure-time checks depend on this).
  - fetch path: after reading and JSON-parsing the registry response (Jackson mapper unchanged), for **each loaded compiler of the raw type**: consult the **poison cache** `(schemaId, TreeType)` first — if present (per `negativeCacheTtl`), record the flavor as failed with the cached message **without recompiling**; otherwise `compiler.compile(new ContentId(id), schemaText)`; success ⇒ artifact into the flavor map; `RuntimeException | StackOverflowError` ⇒ insert into the poison cache (subject to `maxCacheEntries` accounting as today) and record the failure **message** in the flavor map. Build the `SchemaEntry` (empty map for unmatched raw type — cached without TTL like any positive entry), cache once by id. 404 / transport / non-404-4xx semantics unchanged.
  - poison cache implementation: extend the existing negative-cache machinery with a `(int, TreeType)`-keyed variant (today's code has an id-keyed one; refactor to share the LRU/TTL logic, or a parallel map — **(session)**, but the observable semantics pinned here and in §1.8 are not negotiable).
  - startup log (slf4j, once per client construction): `schema.compilers resolved: <rawType> -> <token> -> <class> (<codeSource>)` per flavor; plus a line for each loaded compiler that matched no fetch so far? No — just the map. Captured-logger test (§7 step 3).
  - **thread-safety:** the fetch executor is unchanged; entries are immutable; the poison map follows the existing cache's locking.
- `SchemaRegistryClientFactory.create(Config, Context)`: after existing config validation, enumerate `context.pluginImplementationNames(SchemaCompiler.class)`, de-duplicate by `Class`, `pluginInstance(...)` each (catch failures → `PluginConfigurationException` naming the implementation name and cause). **Then bind parser options** (§3): if the service config's `compilerOptions` is present it must be a JSON object; its keys are matched case-insensitively against the loaded compilers' tokens — an unmatched key ⇒ `PluginConfigurationException` naming the stray keys and the loaded tokens (fail closed — a typo must not silently no-op); each configured subtree is serialized to compact JSON (a provided-scope Jackson mapper) and passed to that compiler's `configure(String)`; a `configure` failure ⇒ `PluginConfigurationException` naming the token and the cause; compilers with no configured options receive `configure(null)`. Only then `SchemaCompilers.of(compilers)` (wrap `IllegalArgumentException` → `PluginConfigurationException` with the message verbatim — it already names classes and code sources), construct the client with it. The `Config` record gains `compilerOptions` (`Map<String, Object>` — binder-agnostic, Jackson-annotated `@JsonProperty`), and the factory javadoc/config example gains an optional `compilerOptions:` block with the strict-binding semantics. The startup log gains, per flavor, the **keys** of the bound options (never values). Factory tests use a **fake initialisation context** (supply mock plugins + names) and additionally assert: options reach the intended compiler (a fake compiler captures the JSON string); stray keys fail startup; a failing `configure` fails startup naming the token; `configure(null)` is passed for unconfigured compilers; no `ServiceLoader` is reachable (e.g. an obviously un-registered stray class on the test classpath is *not* discovered).
- `SchemaRegistryClientTest` rewritten around the explicit-`SchemaCompilers` constructor; mock-registry fixture (`MockRegistry`) unchanged in behaviour; new tests per §7 step 3.
- Drop dependencies: `org.apache.avro`, `json-schema-validator` from the module POM; keep `jackson-databind` **provided** (client parses registry JSON); add `manipulation-schema-model`.

**Delete from the framing module:** `SchemaValidation.java`, `AvroSchemaCompiler.java`, `JsonSchemaCompiler.java`, the `SchemaCompiler` source, plus `validate/` package; move their tests to the owning modules (steps 2/4/5 own them there).

**Docs:** framing README per §4.7 step 3 (FR-SR-07 reworded, threat rows replaced per the **downgrade** wording, GenericDatumReader line-51 fix, NFR-SEC-01 evidence moved out). #12 addenda land in step 7, not here.

**Green gate:** `mvn verify` **with** `manipulation-it` (the enforcer still exists and runs on the moved types — its tests must pass unmodified except for imports).

### 9.4 Step 4 — JSON compiler + parser artifact (`manipulation-format-json-jackson2`)

**Goal:** the JSON `SchemaCompiler` and its `PayloadParser<JsonNode>` artifact; strict-mapper sharing with the codec.

**Files** (root package `…format.json.jackson2`):

- `JsonSchemaCompiler.java` (moved from framing module; `@Plugin(configType = Void.class)`; SL entry `META-INF/services/…schema.model.SchemaCompiler` names it; `treeType()` → `TreeType` singleton `Jackson2.INSTANCE`; `rawSchemaType()` → `"JSON"`; `compile(key, schemaText)`: parse with the strict mapper, dialect via `SpecVersionDetector.detectOptionalVersion(node, true)` (absent/2020-12 default, unrecognised ⇒ `RegistryContentException` — unchanged semantics), compile against `JsonSchemaFactory.getInstance(version, builder -> builder.schemaLoaders(l -> l.add(DisallowSchemaLoader.getInstance())))` with a `SchemaValidatorsConfig` **base compiled with `failFast(true)`** and annotation collection disabled (verify the 1.5.9 switch — `setLoadCollectors(false)` / `disableUnevaluatedAnalysis()` — and pin it by a test that annotated-keyword payloads validate identically).
- `JsonSchemaPayloadParser.java` — `public final class JsonSchemaPayloadParser implements PayloadParser<JsonNode>`: `schema()` not exposed (Jackson 2 tree only; the codec plan will re-derive); `parse(buffer, options)`:
  1. Decode bytes as strict UTF-8 (single leading BOM tolerated exactly as today, via the same helper approach as `SchemaValidation.decodeUtf8`/`JsonCodec`); malformed input ⇒ `Result.Problems(List.of(new ValidationProblem("parse", "/", rootMessage(e))))`.
  2. Read with the shared strict mapper (below) with **pinned `StreamReadConstraints`**: `maxNestingDepth=1000`, `maxStringLength=5_000_000`, `maxNumberLength=1_000`, `maxNameLength=50_000`, `maxDocumentLength=50_000_000` — i.e. Jackson 2.22's published defaults; restated and pinned by tests; configurable only via #20 later. (`maxDocumentLength` in particular: keep — a Proxy User who needs bigger registry-served documents today is pathological; revisit under #20.)
  3. Feature pinning unchanged from today: `FAIL_ON_TRAILING_TOKENS`, `FAIL_ON_READING_DUP_TREE_KEY`, `USE_BIG_DECIMAL_FOR_FLOATS`; a parse failure of any kind ⇒ `ValidationProblem("parse", "/", rootMessage(e))`.
  4. Validation: if `options.maxProblems() == 1` validate against the compiled (fail-fast) schema directly; else `JsonSchema.withConfig(cfg.failFast(false)).validate(node)` (one `ValidationContext` allocation, verbose mode only — pinned). Map each `ValidationMessage m`: `ValidationProblem(m.getCode(), rfc6901(m.getInstanceLocation()), m.getMessage())`; sort by `(locator, code)`; truncate to `options.maxProblems()`.
  5. Return `Result.Value(node)` when no problems. Never throws for nonconformance.
- `rfc6901(JsonNodePath path)` — package-private static, in this module: iterate `path.getNameCount()` elements — integer elements become `/<index>`, string elements escape `~`→`~0` then `/`→`~1`; prefix with `/`; empty path (root) → `/`. Unit-tested including names with `.`/`[`/`~`/`/` (the networknt `JsonNodePath` segment API is exact; do **not** parse `toString()`).
- Strict mapper split: extract the shared configuration into the module root (extend `FeatureConfigurations.strictMapper`) so **`JsonCodec` and the parser agree** — one strict-mapper implementation; the codec keeps its behaviour (constraints added there change its effective behaviour: document in the codec's Javadoc/README and note in #12's addenda).
- `ServiceRegistrationTest` extended to assert the SL file names the compiler.

**Tests** — per §7 step 4; plus `JsonCodec` strictness suite still green; `rfc6901` round-trip cases; dialect default 2020-12 asserted on a schema without `$schema`; remote `$ref` still never fetched (regression test survives the move).

**Docs** — module README per §4.7 step 4 (untrusted-registry-schemas threat rows); NFR-SEC-01 evidence rows updated to name the parser.

**Green gate:** `mvn verify -pl manipulation-format-json-jackson2`, plus full reactor (a framing module no longer depends on these classes).

### 9.5 Step 5 — `manipulation-format-avro-generic` (new module)

**Goal:** Avro `SchemaCompiler` + `PayloadParser<Object>`; nothing else.

**Module wiring (this change):** new module `manipulation-format-avro-generic` added to the parent POM `<modules>` + `dependencyManagement`; dependencies `manipulation-schema-model`, `manipulation-spi` (compile), `org.apache.avro` (compile, version from `${avro.version}`); no others.

**Files** (package `io.github.tombentley.kroxylicious.manipulation.format.avro.generic`):

- `AvroSchemaCompiler.java` — `@Plugin(configType = Void.class)`; SL entry; `rawSchemaType()` → `"AVRO"`; `treeType()` → `AvroGeneric.INSTANCE`; `compile(key, schemaText)`: fresh `new Schema.Parser().parse(schemaText)` per call (unchanged); `AvroRuntimeException` → `RegistryContentException` (unchanged); **`configure(String optionsJson)` override**: `null` / `{}` ⇒ defaults; otherwise parse strictly with the module's Jackson mapper (provided by `manipulation-spi`? — no: the module has no mapper today; add `jackson-databind` provided, or hand-roll strict binding of exactly one key with tree parsing — **(session)**, any correct strict binding is acceptable): exactly one known key `preflightWalk` (boolean, default `true`); anything else — unknown key, non-boolean, non-object, extra nesting — throws `IllegalArgumentException` naming the key and the accepted shape. Store as a field; `compile()` passes it to the artifact constructor. Options immutable after `configure` returns.
- `AvroGenericPayloadParser.java` — `public final class AvroGenericPayloadParser implements PayloadParser<Object>`:
  - constructors: `public AvroGenericPayloadParser(Schema schema)` (walk on), `public AvroGenericPayloadParser(Schema schema, boolean preflightWalk)` (what the configured compiler calls); package-private `boolean preflightWalk()` accessor for binding tests.
  - `public Schema schema()` — exposes the compiled schema for the codec plan (no other accessors).
  - `formatLimitKeys()` — compiler declares `Set.of("avro.maxDeclaredItems")` (not the artifact; the compiler declares it).
  - `parse(buffer, options)`:
    1. (preflightWalk) allocation-free walk, moved from `SchemaValidation` — `walkAvro`, `ItemBudget`, `skipSized`, `MAX_AVRO_DEPTH=1024` become **package-private static** members of the parser class (or a package-private `AvroPreflightWalk` final helper — **(session)**, keep the walk allocation-free and semantics identical). Item budget resolved from `options.formatLimits().getOrDefault("avro.maxDeclaredItems", 1_000_000L)`; `0` disables; the value comes from the *plugin* at configure time — never read per record. Trailing bytes ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s) after the value")`; decode failure or budget/depth exceed ⇒ `ValidationProblem("decode", "/", rootMessage(e))`.
    2. materialising read via `new GenericDatumReader<>(schema).read(null, decoder)`; `IOException | RuntimeException` ⇒ same `("decode", "/", …)` shape.
    3. `Value((Object) record)` or `Problems`. ByteBuffer handling: if `buffer.hasArray()` decode the window without copying; else copy once.
- Buffer lifecycle: the buffer is consumed exactly once (§1.7); the plugin passes its own copy.
- Javadoc + module README carry: two-pass cost, the walk-off toggle as the OOM opt-out (§4.5 wording), `0` disables the budget, locators stay `/`.

**Tests** — per §7 step 5; plus a declaration-depth bomb (nested records) hitting `MAX_AVRO_DEPTH`; an array-count bomb with a low `formatLimits` bound from a hand-built `ParseOptions`; walk-off path yields reader-side errors as `decode` problems (documented behaviour, not the default); the compiler's `formatLimitKeys()` content.

**Docs** — module README per §4.7 step 5 (threat model, not a feature list); `AGENTS.md` module list; root README table.

**Green gate:** `mvn verify` full reactor.

### 9.6 Step 6a — payload-scope validation plugin (`manipulation-schema-registry`)

**Goal:** `SchemaRegistryValidate` (the plugin name; class simple name == plugin name). Record-scope enforcer untouched in 6a.

**Files:** `SchemaRegistryValidate.java` (package `…schemaregistry`), `SchemaRegistryValidateTest.java`, `SchemaRegistryValidateBindingTest.java` (YAML binding via the proxy's parser, if a pattern exists — mirror `SchemaRegistryEnforceBindingTest`), service-registration assertions, module README gains the plugin section.

**Config** (`@Plugin(configType = Config.class)`; `ServiceFactory`-style naming as siblings):

```java
public record Config(
        @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,             // required
        @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer avroMaxDecodedItems, // → formatLimits
        @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String treeType) {}
```

Validation at binding/configure time: `service` non-blank ⇒ else `PluginConfigurationException` ("service must be configured, e.g. service: registry"); `avroMaxDecodedItems != null && < 0` ⇒ `PluginConfigurationException`.

**`configure(config, context)` flow (pinned — order matters):**

1. Resolve `service` (step above). `client = context.serviceClient(SchemaRegistryClient.class, service)`; failure/null ⇒ `PluginConfigurationException` naming the service (mirror the enforcer's error text).
2. **Resolution checks via `client.compilers()`:**
   - `treeType != null`: `knownTokens()` contains it? no ⇒ `PluginConfigurationException` listing supported names; yes ⇒ proceed (uniqueness is resolution's guarantee; if the token ever maps to >1 loaded class, fail naming the candidates — defensive, cannot happen).
   - `avroMaxDecodedItems != null` (explicitly set): `declaresFormatLimitKey("avro.maxDeclaredItems")`? no ⇒ `PluginConfigurationException` naming the loaded compilers and the keys they declare (or "no loaded compiler declares formatLimit keys").
   - `treeType == null`: any raw type of `byRawType()` with >1 token ⇒ `PluginConfigurationException` naming every ambiguous raw type, its candidate classes and code sources, ending: "set `treeType:` to one of the listed names". (Global rule, decision 36.)
3. Build `ParseOptions`: `maxProblems = 1`; `formatLimits = Map.of("avro.maxDeclaredItems", items)` where `items` = configured value or `1_000_000L` (always present, per §1.9). Defensive truncation at the call site regardless (§1.7).
4. Return the transform lambda capturing `client`, `options` and the `treeType` (nullable).

**Transform flow (pinned):**

1. `ByteBuffer src = member.bytes()` — if the service is asked to apply to an absent member it is never invoked (absent members never reach payload steps).
2. Copy remaining bytes to `byte[]` (record buffers do not escape).
3. `ConfluentFraming.read(ByteBuffer.wrap(copy))` — `null`/incomplete ⇒ failed stage, permanent, message: `<what> is not in Confluent wire format (expected magic byte 0x00 and a 4-byte schema id)` where `what` = "record key"/"record value"/"header <name>" (derive the member kind from `PayloadContext`'s member identity? — `PayloadContext` does not expose which member this is; **(session):** use a constant phrase like `"member"` or thread the member kind via the nested `Via` label the framework provides to `ApplyTo`'s attribution — simplest acceptable: message says `"member is not in Confluent wire format…"`; attribution to step/plugin comes from the pipeline fold).
4. Mint nothing per record; use the wire id directly for the cache key (client mints `ContentId` at its seam — do not duplicate).
5. `client.schemaForIdAsync(frame.schemaId())` → `thenApply`:
   - `entry.compiledAs(PayloadParser.class, resolveToken(entry))` — `resolveToken`: if `treeType != null`, the `TreeType` matching by `name()` among `tokensFor(rawType)` — resolve against the *loaded* token objects, not a reconstructed singleton; else the single token of `tokensFor(rawType)` (configure-time guaranteed unambiguous); absent/ambiguous ⇒ `RegistryContentException` propagates (permanent).
    - parse the post-frame slice of the copied array (i.e. what `frame.payload()` points at);
   - on `Result.Value` ⇒ **return `member` (reference-identical)** — do not call `context.write`; do not construct a new `Payload`.
   - on `Problems` ⇒ throw `SchemaConformanceException(problems)` from inside the stage's completion (i.e. complete exceptionally with it).
   - `RuntimeException | StackOverflowError` from `parse`/`compiledAs` other than the typed ones ⇒ wrap into `SchemaConformanceException(List.of(new ValidationProblem("artifact-error", "/", rootMessage(e))))` (§4.4) — permanent, attributed, never a `RegistryContentException`.
   - `RegistryContentException` from `compiledAs` (absent flavor / failed flavor / unsupported raw type) propagates unchanged — permanent, by design (§1.9; never cached as validation outcome).
6. Unframed/unsupported/transport/404/4xx behave exactly as the enforcer does today, with the same exception types; `SchemaRegistryClient`'s executor still does the fetch — the assembly thread never blocks.

**Consistency checks for the session not to miss:** (i) no `CodecTag`, no re-encode, no `member.write(...)`; (ii) `ApplyTo`-nested attribution shows up in `recordErrors` — assert in an `*IT`-style test only in 6b; in 6a assert via the pipeline test used for other nested plugins, if one exists, else unit-test the transform in isolation; (iii) `ServiceRegistrationTest` must still not list a record-scope enforcer after 6b (6a leaves it listed — it is deleted in 6b).

**Green gate:** `mvn verify -pl manipulation-schema-registry` then full reactor (6b follows).

### 9.7 Step 6b — delete the enforcer; sweep everything

**Deletions:** `SchemaRegistryEnforce.java` and its test trio (`SchemaRegistryEnforceTest`, `SchemaRegistryEnforceBindingTest`, `SchemaRegistryEnforceBatchTest`) — **adapt, not copy**: the binding/binding-error cases and the batch-level ApplyTo-nesting cases become the plugin's tests (many already ported in 6a); remaining tombstone/absent behaviour lives in `ApplyTo`'s own tests (untouched) — delete the now-redundant ones. SL file `RecordTransformService` drops the entry; `ServiceRegistrationTest` rewritten; `package-info.java` javadoc updated (service-name mention).

**Sweep checklist** (each verified by grep afterwards; `git mv` for the demo):

| From | To |
|---|---|
| `demo/schema-registry-enforce/` | `demo/schema-registry-validate/`; `proxy-config.yaml` rewritten in the real grammar (`ApplyTo` + `onAbsentMember: fail` on the tombstone case; two blocks example in comments); README rewritten (FR rows → FR-SR-01 reworded; demo still hand-frames; expected output updated: `onAbsentMember` behaviour now via `ApplyTo`) |
| `manipulation-it/…/SchemaRegistryEnforceIT.java` | `SchemaRegistryValidateIT.java` — nested under `ApplyTo` blocks; test names keep parity (tombstone case now exercises `onAbsentMember: fail` on the wrapping `ApplyTo`); `registryOutageYieldsUnknownServerError` preserved; `headerFramedRecord*` cases removed (headers are out of scope for the payload plugin — see ADR 0018 supersession note in 6a's README diff; header-carried ids remain #17) |
| `docs/_modules/ref-plugin-schema-registry-enforce.adoc` | `ref-plugin-schema-registry-validate.adoc` — same skeleton; config table (`service`, `avroMaxDecodedItems`, `treeType`); failure table (framing, unsupported raw type, non-conformance → `INVALID_RECORD`; outage → `UNKNOWN_SERVER_ERROR`); migration callout showing the `ApplyTo`-wrapped `onAbsentMember: fail`; referenced from the aggregator where the old page was |
| referencing docs pages | `ref-member-targets.adoc`, `ref-member-targets-config.adoc`, `ref-startup-validation.adoc`, `ref-complete-examples.adoc` (example pipeline now `ApplyTo`+`SchemaRegistryValidate`), `con-named-services.adoc`, `con-fail-closed.adoc` (`SchemaRegistryEnforce` → `ApplyTo`/`SchemaRegistryValidate` wording), `proc-installing.adoc` (install table row), `proc-codec-using-plugin.adoc` only if it mentions the enforcer (grep), `proxy-user-reference.adoc` example blocks (grep) |
| `manipulation-sdk/README.md` | FR-SR-01 row → `SchemaRegistryValidate` (nested under `ApplyTo`); `manipulation-it/README.md` row renamed accordingly; `manipulation-schema-registry/README.md` rewritten for the single plugin (records §4.7 step 6a/6b wording) |
| `docs/spi-compatibility.adoc` | untouched in 6b (step 7 owns it) |

**Verification:** the grep from §7 step 6b; `mvn verify` full reactor including ITs; the demo's `run-demo.sh` is **not** run (no Podman in this environment) — but the README is rewritten to the new expected output, and #12's checklist item "verify the demo" stays open and points at the renamed directory.

### 9.8 Step 7 — docs & compatibility registers

- `docs/spi-compatibility.adoc`: new subsection in the pre-freeze additions list: step-1 additions (`spi.payload` types; `spi.error.SchemaConformanceException`); explicitly note no existing type changed interpretation.
- `docs/_modules/proc-installing.adoc`: module table gains `manipulation-schema-model`, `manipulation-format-avro-generic`, and the correct plugin names for `manipulation-schema-registry` (`SchemaRegistryValidate` nested under `ApplyTo`) — if 6b already landed this, this step only verifies.
- `docs/plugin-developer-guide.adoc`: new "registry-compiled parsers" section — what a `SchemaCompiler` plugin author must satisfy (obligations from §3, token uniqueness, `formatLimitKeys` semantics, `PayloadParser` contract), pointing at `manipulation-schema-model`'s Javadoc as the contract (no restating).
- `_modules/proc-codec-using-plugin.adoc`: unchanged unless it references the enforcer (grep).
- `#12` release-notes body: paste §6's addenda (issue edit via `gh issue edit 12`); and add/tick the release-blocking checklist item **"6a and 6b both landed (no intermediate release carries both plugins)"** — the #12 cut is blocked on it (§4.6).
- `grep -rn "2026-12-service-factory-context" dev/` — must return nothing (that stale reference is already fixed in this revision; keep it that way).

### 9.9 Steps 8 & 9 — ADR and follow-ups

Step 8: next free ADR number (0020); content per §5 step 8; set `Status: Superseded by 0020` + one-line rationale on ADR 0018 (and the partial supersedes on 0014/0016); add the index line; delete this plan (`git rm dev/plans/2026-12-format-extraction.md`); the plan's open questions are all settled by then — if any survived implementation, they are ADR follow-ups, not silently dropped.

Step 9: file the follow-up issues (networking-safe text in each: problem, constraints, pointers to this plan's sections) — framing⇄registry config-time check; Avro path-tracking locator; fused budgeted `DatumReader`; tree-reuse in the validation plugin via a held flavor codec; non-gating validation benchmark; metrics codes (feeds #21); canonical cross-registry format naming (rebase of #34).
