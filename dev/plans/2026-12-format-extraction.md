# Plan — Format-module extraction and payload-scope schema validation

**Status:** proposed; nothing implemented. PR #15 merged 2026-12-16 (`cad74c5`); this plan executes against `main`. Reworked 2026-12-17 after a second design review (token-keyed compiler resolution; the artifact becomes an SPI `PayloadParser`; the record-scope enforcer is deleted). It builds on ADR 0014 (format-module naming and packaging, partially superseded here), ADR 0016 (framing-family modules, partially superseded here), ADR 0017 (client failures and caching) and ADR 0018 (schema-registry enforcer scope — **reopened and superseded here**). The Avro **codecs** (`RawAvroCodec`, `RegistryAvroCodec`, `ConfluentAvroCodec`) are split out into the companion plan `2026-12-avro-codecs.md`, which starts once step 5 here has landed. This plan creates `manipulation-format-avro-generic` with the compiler and its parser artifact only.

**Prerequisite:** #33 (planned in `2026-12-service-factory-context.md`), which gives `ServiceFactory.create` an initialisation context exposing the runtime's `pluginInstance` / `pluginImplementationNames`. Compiler discovery uses it (§3); this plan does not duplicate the runtime's plugin loading.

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
| `SchemaCompiler` | interface | A Kroxylicious plugin interface: implementations are `@Plugin(configType = Void.class)` and registered in `META-INF/services` (§3). `String rawSchemaType()` (case-insensitive), `TreeType treeType()` — the ecosystem this compiler's artifacts speak — `Object compile(SchemaId key, String schemaText)` (key for attribution only), `Set<String> formatLimitKeys()` (the `formatLimits` keys its artifacts honour; default empty). The javadoc states the **obligations** (§3). |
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

The artifact returns `Result.Value(node)` or `Result.Problems(≤ maxProblems, ≤ MAX_PROBLEMS, control-char-escaped)`. It never throws for a bad payload; semi-trusted-artifact mapping (§4.4) still applies at the call site.

Also gains: nothing else. `JsonSchemaConformance` as a separate class does not exist. New code goes in the module root package; transformations stay in their own packages (ADR 0014). Do **not** redo the PR #15 rename (`7571916`).

### 1.5 `manipulation-format-avro-generic`, new (compiler and parser only)

- `AvroSchemaCompiler` (moved). `@Plugin`, SL-registered, `treeType() = AvroGeneric`. `Schema.Parser` per call. Its artifact is a **`PayloadParser<Object>`** (top type `java.lang.Object`; the token, not the class, identifies the ecosystem) exposing the parsed `Schema` for the codec plan. `formatLimitKeys() = {"avro.maxDeclaredItems"}`.
- The parser's `parse(buffer, options)` runs, in order: **(a)** the allocation-free `BinaryDecoder` walk from #15 — bounded by the item budget (`formatLimits["avro.maxDeclaredItems"]`, default 1,000,000, `0` disables) and `MAX_AVRO_DEPTH` (1024), discarding values, so it cannot allocate proportionally to attacker-declared repetition counts; **configurable within the parser** (construction-time; a Proxy User may disable it — see "deliberately not doing" §7 for why per-call is wrong) and **on by default**; a payload leftover ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s) after the value")`; a decode failure ⇒ `ValidationProblem("decode", "/", rootMessage(e))`. **(b)** The materialising read into `GenericRecord`/datum tree, which can no longer declare repetition the walk didn't already bound; an `IOException | RuntimeException` there maps to the same `("decode", "/", …)` problem shape. From the outside the outcome is uniform: either `Problems` (a bounded list; the record is failed) or `Value(root)`.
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

Compilation is a compile-at-fetch-time, cache-forever affair — it must never happen on a record thread. Fetch-time eager compilation is kept, with the key widened:

- At fetch, the client compiles the schema text **once per loaded compiler for the raw type** (usually exactly one — the single-flavor deployment pays exactly what it pays today). The entry carries the unmodifiable `TreeType → artifact` map.
- **Per-flavor compile outcomes live inside the entry**, not in a second cache key: a flavor whose compiler fails to compile is recorded as failed in the entry (with the failure). Consumers of that flavor get `RegistryContentException` naming the flavor at `compiledAs` — fail closed — while other flavors of the same id are served normally. The client caches the entry once, by id. Validation faults (`SchemaConformanceException`) are never typed as registry content failures, so no record-time outcome can poison a schema id at all.
- The validation plugin's `compiledAs(PayloadParser.class, token)` resolves its flavor's artifact from the map.
- Laziness was considered and rejected: compiling on first use would either happen on a record thread or force a second round-trip seam; for the deployments this project targets, eager per-flavor compile at fetch time is strictly simpler and costs one artifact per loaded flavor per id.

### 1.9 The record-scope enforcer is deleted; validation is a payload plugin

`SchemaRegistryEnforce` (record scope) is **deleted**, not recast in place and not kept for "later". Validation ships as a payload-scope plugin, `SchemaRegistryValidate`, configured in an `ApplyTo` step against the members to validate — key and value independently, in whatever pipeline the Proxy User assembles around it:

```yaml
- plugin: ApplyTo
  config:
    targets: [recordValue]
    steps:
      - plugin: SchemaRegistryValidate
        config:
          service: registry            # required; SchemaRegistryClientFactory named service
          avroMaxDecodedItems: 1000000 # optional; default 1000000; 0 disables (mapped to formatLimits)
          treeType: avro-generic       # optional; see below
```

- **Validation is observe-only.** The plugin strips the framing inline (magic byte + 4-byte id; a member that is not Confluent-framed fails permanently with a legible message, as today), parses only the post-frame bytes with the schema's `PayloadParser` for the configured flavor, and **returns the member payload reference-identical** on success — no copy, no re-encode, no write. On failure it throws `SchemaConformanceException` (permanent). There is no re-encode path and no `CodecTag` interaction.
- **`onAbsentMember` and `recordMembers` disappear** — payload steps are never invoked for absent members (the pipeline skips them), and targeting is expressed by the `ApplyTo` block's `targets`, not the plugin. **Migration hazard:** a deployment that relied on `onAbsentMember: fail` to reject tombstoned members loses that fail-closed policy **with no configuration error** — the new config simply does not express it. Recorded in #12 and the user guide; see §6.
- **`treeType`** is optional. When absent, the plugin uses the only loaded compiler for the raw type; when more than one is loaded (Jackson 2 + Jackson 3 on one classpath — legitimate now), configure-time/startup failure **names the candidates**; the Proxy User names the flavor explicitly (`treeType:`) or removes one. When present, it is matched against the plugin's supported tokens by `name()`; an unknown name fails configuration, listing supported names, and an ambiguous name fails configuration naming the candidate classes (token uniqueness is enforced at resolution, §3). This is what "so long as we somehow know which to use" resolves to: the consumer declares its ecosystem, and ambiguity only ever fails loudly.
- **`avroMaxDecodedItems`** (when configured) becomes `formatLimits["avro.maxDeclaredItems"]`. If set explicitly and no loaded Avro compiler declares `avro.maxDeclaredItems`, configuration fails. A Proxy User bound can no longer silently no-op because the Avro module is missing or replaced (unchanged intent).
- **ParseOptions are built at configure time**, defensively truncated at the call site regardless.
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
| `framing/ConfluentFraming` | stays | `ContentId` minted at the fetch seam |
| main SL file (built-ins) | split | re-created per format module; the framing module ships none |
| test SL file (`BombCompiler`) | dropped | resolution tests pass compilers explicitly to `SchemaCompilers`; factory tests use a fake initialisation context |
| `package-info.java` files | move with their packages | re-anchored |
| plugin README / FR rows / docs (enforcer) | rewritten | FR-SR-01 reworded to payload-plugin enforcement; migration notes in #12 and user guide |

---

## 3. Compiler discovery, through the runtime's plugin registry

Discovery is the Kroxylicious runtime's job, and this plan does not duplicate it: there is no private `ServiceLoader` anywhere.

- Format modules ship `@Plugin(configType = Void.class)` compilers listed in `META-INF/services/…schema.model.SchemaCompiler`. The runtime discovers them exactly like any other plugin: its class loader, its once-per-interface load, its ambiguous-name handling.
- **`SchemaRegistryClientFactory.create(config, context)`** (#33) enumerates `context.pluginImplementationNames(SchemaCompiler.class)` and instantiates each through `context.pluginInstance(...)`. It de-duplicates by `Class`, because the runtime reports both the simple and the fully qualified name of each class.
- It hands the compilers to `SchemaCompilers` (§1.2), which builds the immutable case-insensitive `(rawSchemaType, TreeType) → SchemaCompiler` map. **A duplicate (raw type, token) pair fails configuration**, naming both classes **and their code sources**. Two compilers that claim the *same* capability fail; two that claim different ecosystems (Jackson 2 and Jackson 3 for `JSON`) co-exist. This replaces both behaviours: today's "built-ins always win", and the intermediate plan's single-compiler-per-raw-type rule.
- **Token uniqueness is enforced separately from capability uniqueness.** `name()` is matched by string in configs and logs, and `TreeType` equality holds only within a class, so two third-party ecosystems could both claim the same token (say `avro-generic`) without tripping the `(rawSchemaType, TreeType)` duplicate rule — leaving a `treeType:` config with two string-equal candidates. The resolver therefore also fails configuration when two loaded compilers report the same token name, naming both classes and their code sources, exactly as for duplicate capabilities. A `treeType:` config naming a shared token fails configuration listing the candidate classes. (Related: #34, canonical cross-registry format naming.)
- **Startup log** of the resolved map: raw type → token → class → code source (jar).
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

### 4.5 Avro parser: two passes, configurable
The allocation-free walk exists so nothing downstream can allocate proportionally to attacker-declared counts. With the unified SPI there is no validate-only caller any more, but removing the walk would leave the materialising read unbounded; fusing the budget into a custom `DatumReader` is the follow-up that would pay for one pass. Until then, **both passes run by default** and the walk is construction-time-configurable (`AvroSchemaCompiler`/parser wiring, not per-record options) — "configurable" never means "optionally bounded": with the walk off, the reader's own errors become `decode` problems, but the budget guarantee is silently lost, so the default is unconditionally on and the toggle exists for trusted, profiled deployments only. Documented in the artifact javadoc and the module README.

### 4.6 Why the record-scope enforcer dies instead of lingering
Two validation paths means every bound, locator, escape and failure mapping gets implemented (and drifts) twice. The unified path also reclaims ADR 0018's premise: there is nothing to benchmark against once validation is the ordinary payload stage — the Compare-and-keep behaviour is exactly `Chain` with other payload steps. The enforcer's deletion, the plugin's introduction, the config migration and the threat-model scope-widening all land in one step (step 6), so no intermediate release carries both.

### 4.7 README, threat-model and requirement updates per step (AGENTS.md)
- **Step 1:** `manipulation-spi/README.md` — extend FR-SPI-02/FR-SPI-05 evidence with the new types (no new requirement IDs; they'd cover behaviour this document does not own). `manipulation-spi` threat model: `Result`/`Problems` untrusted-content bounds noted; `SchemaConformanceException` messages carry **at most `MAX_PROBLEMS` bounded, control-escaped but unredacted payload-derived problem fragments** (property names, possibly personal data) into logs and `recordErrors` — bounded and escaped, not redacted; accepted and documented as such. `package-info.java` records that locators are opaque to the engine (RFC 6901 or `/`), never parsed and never used for control flow.
- **Step 2:** new `manipulation-schema-model/README.md`. Also: the `AGENTS.md` module list and the root README table. Threat model must cover (trusted: Proxy User; semi-trusted: third-party `SchemaCompiler` / `TreeType` / `PayloadParser` implementations on the classpath; untrusted: the registry and schema text it serves):
  - Semi-trusted compilers/artifacts and their unenforced obligations (no I/O, bounded compile, bounded result, never throw for non-conformance, thread-safe) — mitigations: startup log, duplicate-capability failure, token-uniqueness failure (§3), `ValidationProblem` bounds, defensive truncation, per-(id, flavor) poison isolation.
  - **Conformance fault typed as content failure** ⇒ poisoned *valid* id/flavor (`RegistryContentException` poison-caches; one non-conformant record would deny service to every valid record for that id for `negativeCacheTtl`) — mitigation: sibling exception type (`SchemaConformanceException`, never cached), acceptance-tested; the poison row covers only per-(id, flavor) compile faults.
  - **Token collision** across `TreeType` classes whose equality holds only within the class — mitigation: duplicate `name()` tokens among loaded compilers fail configuration naming both classes and code sources (§3).
  - **Compile-time resource exhaustion from hostile registry content** (untrusted input, unenforced obligations: exponential combinator blowup, recursive `$ref`, gigantic compiled artifact retained for the cache lifetime); amplified per loaded flavor (compile runs once per flavor per id) — **no mitigation** beyond executor isolation (never the assembly thread, NFR-PERF-02) and per-(id, flavor) cache isolation; obligations are contract, not enforcement; accepted, startup-logged. (Also verify while open: any bound on registry response size before the client's Jackson parse.)
  - **Peak allocation inside validators before truncation** — `MAX_PROBLEMS=10` bounds what is retained, not what networknt/Avro allocate transiently (networknt 2.x has no `maxEvaluationSteps`; the Avro materialising read is bounded only because the walk runs first) — **no mitigation** in the Jackson 2 build; fail-fast default (`maxProblems = 1`); residual accepted by the Proxy User.
  - **Peer-compiler shadowing**: a lone third-party compiler replaces the shipped one for its flavor (may resolve remote `$ref`s, ignore `avro.maxDeclaredItems`, rubber-stamp) — **accepted**, no technical enforcement; startup log + Proxy User classpath ownership; assisted by the duplicate-capability failure for the ambiguous case (§3). Note this **downgrades** the old "built-ins always win" guarantee; the README must say so, not restate the old one.
  - **Cross-registry id confusion**: two Confluent-family registries both mint `ContentId(7)` — `SchemaId` namespaces the id *kind*, not the registry *instance* — **no mitigation here**; cross-registry keying is the codec plan's (#34 rebased).
- **Step 3:** `manipulation-framing-confluent/README.md` rewritten to the slimmed scope; the already-false "Avro: per-call `GenericDatumReader`" row corrected (one-line fix PR ahead of this plan if it lands first); FR-SR-07 becomes "schema types plug in as `SchemaCompiler` plugins keyed by (raw type, tree type), discovered by the proxy runtime; duplicates of identical capability fail startup". The threat-table row that read "built-ins win their raw type" is a **downgrade, not a like-for-like rewrite**: a lone third-party compiler now silently replaces the shipped behaviour for its flavor, detected only by the startup log (accepted risk, §3 — record it as such, with the duplicate-capability and token-uniqueness failures as the loud cases). The poison-cache row becomes per-(id, flavor) (improved blast radius — a flavor-scoped content failure no longer denies service to other flavors of the same id); the "Registry lies about the raw type" row keeps the case-insensitive raw-type matching but drops the built-ins-win clause; compile-at-fetch now runs **once per loaded flavor per id** (CPU amplification bounded by the flavor count; hostile-schema compile exhaustion — see step 2 — has **no mitigation**). NFR-SEC-01 evidence moves to format modules.
- **Step 4:** `manipulation-format-json-jackson2/README.md`. Registry-served schemas become a new **untrusted** input, run inline on the calling thread when cached. New threat rows: regex backtracking via `pattern`/`patternProperties`: **no mitigation** yet (#35); combinator and recursive-`$ref` CPU: **no mitigation**; `uniqueItems`: hash-based, accepted; peak validator memory: `StreamReadConstraints` + fail-fast; residual accepted by the Proxy User; peak problem-list allocation before sort-then-truncate (networknt 2.x has no `maxEvaluationSteps`): **no mitigation**; fail-fast default bounds it at `maxProblems = 1`; residual accepted by the Proxy User; payload content in locators/messages: escaped and bounded (not redacted — see step 1); `StreamReadConstraints` pinned with no Proxy User knob until #20.
- **Step 5:** new `manipulation-format-avro-generic/README.md`; `AGENTS.md` list. The README lists "pre-flight walk, item budget, two-pass cost" as *architecture*, and carries a threat model, not a feature list. Required threat rows (trusted: Proxy User; semi-trusted: the compiler artifact and any third-party `AvroSchemaCompiler` replacement; untrusted: registry responses and the payload bytes):
  - **Attacker-declared repetition counts vs heap** — mitigation: allocation-free `BinaryDecoder` walk bounded by `avro.maxDeclaredItems` (default 1 000 000; `0` disables) and `MAX_AVRO_DEPTH` (1024) runs *before* any materialising allocation; walk discards values, allocates nothing proportional to declared counts.
  - **The walk-off toggle** (construction-time, "trusted, profiled deployments only", §4.5): with it off, the budget guarantee is silently lost and the reader's own errors merely become `decode` problems — mitigation: default unconditionally on, never a per-record option; documented loudly as an OOM opt-out not to combine with untrusted traffic.
  - **`avro.maxDeclaredItems: 0` disables the bound entirely** — accepted (Proxy User's explicit choice); config key check against loaded compilers (§1.9) prevents the silent no-op case.
  - **Hostile compiled schema, compile-time cost** (deep nesting, huge unions/branches) — **no mitigation**; executor isolation only (see step 2); obligations are contract, not enforcement.
  - **Deep nesting → `StackOverflowError`** in walk or read — mitigated at the call site: mapped to a permanent, step-attributed failure (§4.4); never crashes the pipeline.
  - **Two-pass cost** (walk + materialising read on every payload) — accepted availability trade (CPU per validated record roughly doubles); fused single-pass `DatumReader` is a filed follow-up.
  - **Locators stay `/`** — no payload-derived content in locators today; the path-tracking-locator follow-up must re-do the payload-content analysis (escaping/bounds) when it lands.
  - **Trailing garbage / non-exhaustive decode** — rejected (`trailing-garbage` problem); partial conformance never passes.
- **Step 6:** `manipulation-schema-registry/README.md` rewritten for the payload plugin: scope widening, `formatLimits` plumbing and its configure-time key check, `SchemaConformanceException`, FR-SR-01 reworded to "conforms per the raw type's compiled `PayloadParser`". Threat model updated with these rows: payload plugin; returns input reference-identical on success (no copy, no re-encode, no framing risk); failure path carries the bounded, escaped list; **`SchemaConformanceException` is never typed as `RegistryContentException`** so one non-conformant record cannot poison a valid id/flavor (acceptance-tested; the poison row covers compile faults only); **scope widening** — any raw type whose compiled artifact is a `PayloadParser` is enforced, and enforcement is only as strict as the installed, semi-trusted parser (accepted; the Proxy User owns the classpath); **`onAbsentMember: fail` disappears with no configuration error** — deployments that relied on it to fail tombstoned members silently lose that control, flagged as a migration hazard in #12 and the user guide; **`treeType` ambiguity** fails configuration naming the candidate classes (unique tokens enforced at resolution, §3). User guide + example rewritten (`ApplyTo` block, migration snippet calling out the `onAbsentMember: fail` loss). Old enforcer tests adapted, not copied.
- **Step 7:** parent POM `modules`/`dependencyManagement`/properties; `docs/` module lists (`_modules/proc-installing.adoc`, `_modules/proc-codec-using-plugin.adoc`, `plugin-developer-guide.adoc` — new "registry-compiled parsers" section); `docs/spi-compatibility.adoc` (the step-1 additions recorded as pre-freeze additions).

---

## 5. Sequencing

Each step must be green. Steps 1→2 are ordered; steps 4 and 5 are independent of each other; step 6 needs 4 and 5; step 7 needs 6; step 8 needs everything.

1. `feat(spi): payload validation vocabulary — PayloadParser, Result, ValidationProblem, ParseOptions, SchemaConformanceException`. Additions only to `manipulation-spi`; bounds, escaping, `Result.Problems` self-truncation, `Value` null-rejection; package-info and READMEs updated in the same change.
2. `feat(schema-model): introduce `manipulation-schema-model``. `SchemaId`, `TreeType` (+ built-in values), `SchemaEntry` (flavor map; `compiledAs(Class, TreeType)`), `SchemaCompilers` (code-source diagnostics), exceptions, and tests.
3. `refactor(framing-confluent)!: move registry model to manipulation-schema-model`. Relocations, `ContentId` at the seam, client takes `SchemaCompilers`, per-flavor eager compile at fetch, per-(id, flavor) negative cache; `SchemaRegistryClientFactory` discovers compilers through the #33 context and logs the map; drop avro/networknt. Requires #33. The `!` is because `SchemaEntry`'s key/lookup changes and `SchemaCompilers` is not binary-compatible with its previous (never-released) shape.
4. `feat(format-json-jackson2): JSON schema compiler + PayloadParser artifact`, including `StreamReadConstraints`, fail-fast, shared strict mapper with the codec.
5. `feat(format-avro-generic): new module with compiler + PayloadParser artifact` (pre-flight walk; item budget; `MAX_AVRO_DEPTH`; trailing-garbage rule). This unblocks `2026-12-avro-codecs.md`.
6. `feat(schema-registry-validate): payload-scope validation plugin replaces the record-scope enforcer`. Covers configure-time `ParseOptions` + key check, framing read inline, `SchemaConformanceException` mapping, reference-identical pass, `treeType` selection and ambiguity failure, and the deletion of `SchemaRegistryEnforce`. FR-SR README rework + threat model; user-guide migration snippet (flagging the `onAbsentMember: fail` loss).
7. `chore(docs)`: module lists, compatibility notes (SPI additions), #12 addenda (§6).
8. Final PR: a new ADR (**"Payload-scope schema validation supersedes …"**) covering: validation as a payload pipeline stage; the unified `PayloadParser`/`Result` contract in the SPI; token-keyed `(rawType, TreeType)` compiler resolution (duplicates = identical capability); the deletion of the record-scope enforcer. Adds `Status: Superseded by` to ADR 0018 (§1.9), ADR 0014 (in part: flavour coexistence per token) and ADR 0016 (in part: duplicates, format-before-consumer). Adds the ADR index line; deletes this plan.
9. File follow-ups: the framing⇄registry config-time check; the Avro path-tracking locator; the fused single-pass budgeted `DatumReader`; tree-reuse in the validation plugin via a held codec; validation benchmark as a non-gating follow-up; metrics codes (feeds #21); canonical cross-registry format naming (rebase of #34). Already filed: #33, #34 (rebased), #35.

---

## 6. Release-notes (#12) addenda

- New unfrozen modules `manipulation-schema-model` and `manipulation-format-avro-generic`.
- **SPI additions (manipulation-spi):** `spi.payload.PayloadParser`, `spi.payload.Result` (sealed: `Value` / `Problems`), `spi.payload.ValidationProblem`, `spi.payload.ParseOptions`; **new SPI exception** `spi.error.SchemaConformanceException` (permanent). No existing type changed.
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException` and `SchemaCompiler` carry `SchemaId` and `TreeType`.
- **Breaking (plugin replacement):** `SchemaRegistryEnforce` (record scope) is **removed**. Validation is `SchemaRegistryValidate` (payload scope), configured inside an `ApplyTo` step targeting `recordKey` and/or `recordValue`. `recordMembers` and `onAbsentMember` no longer exist as plugin config (targeting lives in `ApplyTo`; absent members are skipped by the pipeline). `avroMaxDecodedItems` unchanged in meaning and default. Migration example in the user guide. **Migration hazard, called out explicitly:** deployments that used `onAbsentMember: fail` to fail tombstoned members lose that fail-closed policy with **no configuration error** — absent members are simply skipped by the pipeline; the fail-closed tombstone policy must be re-expressed in the pipeline or the gap accepted.
- Compilers are Kroxylicious plugins (`@Plugin`), discovered by the proxy runtime. Duplicates of identical (raw type, tree type) capability **fail startup**; different ecosystems co-exist; the resolved map is logged. **Token names are unique across loaded compilers**: two compilers reporting the same `TreeType.name()` from different classes fail startup naming both classes and code sources. A **lone third-party compiler replaces the shipped one** for its flavor without error (startup-logged only) — the previous "built-ins always win" behaviour is removed.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`; co-install the format modules.
- Explicit `avroMaxDecodedItems` without an Avro compiler that honours it fails configuration.
- Any raw type whose compiled artifact is a `PayloadParser` is enforced; strictness is the installed parser's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded and control-character-escaped). By default one problem is reported per member (at most 10). The member fails with `SchemaConformanceException` (permanent; not a `RegistryContentException`).
- `ValidationProblem.code` is not a metrics label.

---

## 7. Acceptance criteria and explicitly not doing

Acceptance (each a test):
- step 1: `Problems` truncates to `MAX_PROBLEMS` and rejects an empty list; `Value` rejects a null root; `ValidationProblem` truncates `code`/`locator`/`message` and escapes CR/LF/control chars; `ParseOptions` clamps `maxProblems` to `1..10` and rejects negatives;
- the factory finds compilers only through the initialisation context (a fake context supplying a compiler is used; nothing else is); a compiler reported under both its simple and its fully qualified name is used once;
- two compilers for the same raw type but different `TreeType`s both load and both resolve; a duplicate `(rawType, token)` pair ⇒ startup failure naming both classes and code sources; two compilers reporting the same `TreeType.name()` from different classes ⇒ configuration failure naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing the candidates;
- unsupported raw type ⇒ permanent failure naming it (plugin-level);
- `avroMaxDecodedItems` reaches the item budget (plugin-level bomb payload with a low bound);
- explicit `avroMaxDecodedItems` with no Avro compiler ⇒ configuration failure;
- a throwing third-party `parse()` ⇒ attributed permanent failure (plugin-level);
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
- Conformance bounds are parser construction-time config only; `ParseOptions` carries per-record knobs (`maxProblems`, `formatLimits`) and nothing else.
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
27. Renames are contained: plan title updated; no module renames; plugin name is `SchemaRegistryValidate` (changeable at step 6 if a better name emerges, recorded in #12 either way).

Threat-model follow-up review (2026-12-17, against the module READMEs):

28. **Token uniqueness is enforced separately from capability uniqueness.** Two loaded compilers reporting the same `TreeType.name()` from different classes fail configuration naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing candidates. The loud-failure guarantee holds for the string-matching path, not just for value equality (§1.2, §1.9, §3; acceptance-tested).
29. **New threat rows are specified per module in §4.7**, replacing sketches: schema-model gains conformance-vs-content poison isolation, token collision, compile-time resource exhaustion (no mitigation; executor isolation only; per-flavor compile amplification), peak pre-truncation validator allocation (no mitigation in networknt 2.x), peer-compiler shadowing (accepted risk, downgraded "built-ins win"), and cross-registry `ContentId` confusion (no mitigation here; codec plan's). The avro-generic README is a threat model, not a feature list (walk-off toggle as the OOM opt-out; `0` disables the item budget; `StackOverflowError` mapped at the call site; two-pass cost accepted). The SPI README records that `SchemaConformanceException` messages carry bounded, escaped, **unredacted** payload-derived fragments.
30. **"Built-ins always win" is removed, not reworded.** The lone-third-party-compiler replacement is accepted (startup-logged only, classpath owned by the Proxy User); the framing-confluent threat table must carry the downgrade instead of the old guarantee (step 3).
31. **`onAbsentMember: fail` disappears silently** on upgrade (payload steps are never invoked for absent members) — a fail-closed tombstone policy is lost with no configuration error. Flagged as a migration hazard in #12 and the user guide (§1.9, §4.7 step 6, §6).
