# Plan — Format-module extraction from `manipulation-framing-confluent`

**Status:** proposed; nothing implemented. PR #15 merged 2026-12-16 (`cad74c5`); this plan executes against `main`. It builds on ADR 0014 (format-module naming and packaging), ADR 0016 (framing-family modules) and ADR 0017 (client failures and caching), and supersedes parts of ADR 0016 (§5, step 8). The Avro **codecs** (`RawAvroCodec`, `RegistryAvroCodec`, `ConfluentAvroCodec`) are split out into the companion plan `2026-12-avro-codecs.md`, which starts once step 4 here has landed. This plan creates `manipulation-format-avro-generic` with the compiler and conformance checker only. That reverses the earlier decision of *"no format modules before a consumer exists"*.

**Prerequisite:** #33 (planned in `2026-12-service-factory-context.md`), which gives `ServiceFactory.create` an initialisation context exposing the runtime's `pluginInstance` / `pluginImplementationNames`. Compiler discovery uses it (§3); this plan does not duplicate the runtime's plugin loading.

**Governing constraint:** the freezing release has not been designated (`docs/spi-compatibility.adoc`). This is unfrozen-module work: relocating now is free, later it is painful. Apart from the #33 prerequisite, nothing here edits the SPI-covered modules (`manipulation-records`, `manipulation-spi`).

**Why now:** `manipulation-framing-confluent` has exactly one consumer, the schema-registry enforcer. Moving the format-specific parts out before #16 consumes them is the last cheap moment.

---

## 1. End-state shape

### 1.1 Modules and dependency direction

```
manipulation-spi (SPI-covered; freeze not designated)
        ▲
manipulation-registry        ← NEW, unfrozen, no Kroxylicious dependency
        ▲            ▲                         ▲
framing-confluent    format-json-jackson2      format-avro-generic ← NEW
                     (gains compiler + conformance)
```

- `manipulation-registry` depends on `manipulation-spi` **only** (for `PermanentTransformException` / `TemporaryTransformException`). It knows nothing about framings, encodings, Jackson or Avro.
- Format and framing modules depend on `manipulation-registry`. Framing modules never depend on format modules. A format module may depend on a framing module only for (framing × encoding) codec shells (the codec plan), never the reverse.

### 1.2 New module: `manipulation-registry`

Unfrozen library, published with the project version, **not a plugin**. One purpose: *the schema model a registry serves, below any framing family and above any format.* Package `io.github.tombentley.kroxylicious.manipulation.registry`:

| Type | Kind | Notes |
|---|---|---|
| `SchemaId` | interface (open) | One registry-id namespace. `String describe()`; implementations are immutable records with value equality. §1.6. |
| `SchemaCompiler` | interface | A Kroxylicious plugin interface: implementations are `@Plugin(configType = Void.class)` and registered in `META-INF/services` (§3). `String rawSchemaType()` (case-insensitive), `Object compile(SchemaId key, String schemaText)` (key for attribution only), `Set<String> formatLimitKeys()` (the `formatLimits` keys its artifacts honour; default empty). The javadoc states the **obligations** (§3). |
| `SchemaEntry` | final class | Open container: `SchemaId schemaId()`, `String rawSchemaType()` (verbatim), `isCompiled()`, `compiledAs(Class<T>)`, `unsupported`/`compiled` factories. `compiledAs` **never returns null**: it throws `RegistryContentException` (permanent) for an absent artifact (unknown raw type) or a wrong artifact type, exactly as built today. |
| `SchemaConformance` | interface | Format-agnostic conformance predicate with a bounded result. §1.7. |
| `ConformanceOptions` | record | The single options channel: `maxProblems` plus namespaced `formatLimits`. §1.7. |
| `ValidationProblem` | record | `(code, locator, message)`; bounded and sanitised **in the type**. §1.7. |
| `SchemaCompilers` | class | Pure resolver over a **supplied** collection of compilers: builds the raw-type map; duplicate raw type ⇒ startup failure. It does no discovery of its own, so the module stays Kroxylicious-free. §3. |
| exceptions | moved | `registry.exception`: `RegistryContentException`, `RegistryUnavailableException`, `SchemaResolvingException`, `SchemaNotFoundException` (the last two now carry `SchemaId`). **New:** `SchemaConformanceException extends PermanentTransformException`, a **sibling** of `RegistryContentException`, not a child (§1.7). |

Explicitly **not** here: wire framing, HTTP, caches, codecs, validation rule bodies, any Jackson/Avro/networknt reference.

### 1.3 `manipulation-framing-confluent`, slimmed

Keeps:
- `ConfluentFraming`. `Frame` keeps `int schemaId`; wire fidelity is non-negotiable.
- The Confluent registry client and cache.
- The Confluent `ContentId(int)` record.

Drops `org.apache.avro` and `com.networknt:json-schema-validator`. Keeps `jackson-databind` `provided`, because the client parses registry responses. The networknt exclusion (`me.fabriciorby:maven-surefire-junit5-tree-reporter`) travels to `manipulation-format-json-jackson2`. `SchemaRegistryClient` no longer loads compilers. Its constructor takes the resolved `SchemaCompilers`, built by the factory (§3), and it logs the resolved map at startup.

### 1.4 `manipulation-format-json-jackson2`, extended

Gains `JsonSchemaCompiler` (moved; `@Plugin`, SL-registered) and `JsonSchemaConformance`, which wraps networknt's `JsonSchema` (§4.3). Today's JSON checks move into `problems()` unchanged:
- strict mapper flags: `FAIL_ON_TRAILING_TOKENS`, `FAIL_ON_READING_DUP_TREE_KEY`, `USE_BIG_DECIMAL_FOR_FLOATS`;
- strict UTF-8 with a single tolerated leading BOM;
- 2020-12 dialect default via `SpecVersionDetector.detectOptionalVersion(node, true)`;
- `DisallowSchemaLoader`.

New hardening:
- **Strict, fixed `StreamReadConstraints`** on the payload-parsing `JsonFactory`: `maxNestingDepth`, `maxStringLength`, `maxNumberLength`, `maxNameLength`, `maxDocumentLength`. Values are chosen at implementation time, documented in the javadoc and pinned by tests. Proxy User configurability is deferred to #20.
- **`failFast(true)` when `maxProblems == 1`**, which is the default (§1.7). This bounds peak memory on the common path. Combinators still evaluate branches as needed.

New code goes in the module root package; transformations stay in their own packages (ADR 0014). Do **not** redo the PR #15 rename (`7571916`).

### 1.5 `manipulation-format-avro-generic`, new (compiler and conformance only)

- `AvroSchemaCompiler` (moved). `@Plugin`, SL-registered, `Schema.Parser` per call. Its artifact is `AvroSchemaConformance`, which also exposes the parsed `Schema` for the codec plan. `formatLimitKeys() = {"avro.maxDeclaredItems"}`.
- `AvroSchemaConformance` is the allocation-free `BinaryDecoder` walk as built in #15 (`f9254b1`). It never materialises a datum, so attacker-declared repetition counts cannot drive allocation. The trailing-garbage rule, the declared-element `ItemBudget` and `MAX_AVRO_DEPTH` (1024) move with it. Its locator is `/` (§4.4).
- `META-INF/services/…registry.SchemaCompiler` names `AvroSchemaCompiler`.

Dependencies: `manipulation-registry`, `manipulation-spi`, `org.apache.avro`. Package root `io.github.tombentley.kroxylicious.manipulation.format.avro.generic`.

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
- **Typed ids namespace the id *kind*, not the registry *instance*.** `ContentId(123)` ≠ `GlobalId32(123)`, so a Confluent id and an Apicurio-globalId id cannot confuse each other. Two Confluent-family registries in one JVM, however, both mint `ContentId(7)` for different schemas. `SchemaId` alone does **not** prevent that confusion. Anything keyed across registries (codec tags above all) must add registry identity. The codec plan does this.
- **Config-time framing⇄registry check, later.** Registry clients declare `understoodSchemaIdTypes()`, framings expose `schemaIdType()`, and startup validates the pair. This is filed as a follow-up and not built here.
- **Rejected:** (a) `String` keys erase the namespace information; (b) generics (`SchemaEntry<K>`): the pairing is operator config, not static wiring, they are erasure-hostile in catch clauses, and ServiceLoader goes raw; (c) `long` cannot hold a Glue UUID.

### 1.7 The conformance contract: one predicate, problems as data

```java
public record ValidationProblem(String code, String locator, String message) { }

public interface SchemaConformance {
    /** Ceiling on ConformanceOptions#maxProblems. */
    int MAX_PROBLEMS = 10;

    /** Problems with the payload; empty when it conforms. Never throws for non-conformance.
     *  At most options.maxProblems() problems; a full list may mean more exist. */
    List<ValidationProblem> problems(ByteBuffer payload, ConformanceOptions options);
}

public record ConformanceOptions(int maxProblems, Map<String, Long> formatLimits) {
    /** maxProblems = 1, no format-specific bounds. */
    public static final ConformanceOptions DEFAULT = new ConformanceOptions(1, Map.of());
}
```

There is one signature and no format dispatch at the call site.

- **`maxProblems`** defaults to **1** and is clamped to `1..MAX_PROBLEMS` at construction. The ceiling is absolute. Default 1 (with JSON fail-fast) trades drip-feeding across retries for bounded peak memory. There is no Proxy User knob yet; one could be added as MINOR.
- **`formatLimits`** holds namespaced `long` keys, e.g. `"avro.maxDeclaredItems"` (default 1,000,000). It is defensive-copied and unmodifiable.
  - **Values:** `0` disables a bound, and a **negative value is rejected at construction** (`IllegalArgumentException`). Callers build options at configure time, so a bad value fails configuration, never a record.
  - **Keys:** an artifact ignores keys it does not own (a JSON artifact sees `avro.*`). The fail-closed check sits at the **caller, at configure time**: it validates its keys against the loaded compilers' `formatLimitKeys()`. A key that no loaded compiler declares fails configuration (§1.8). A typo or a missing format module therefore cannot silently drop a Proxy User bound.
- **`ValidationProblem` bounds itself.** The compact constructor rejects nulls. It truncates `code` to 64, `locator` to 256 and `message` to 512 characters (with a trailing `…`). It **escapes control characters** (CR/LF included) as `\uXXXX`. Locators and messages carry payload-derived content (property names, possibly personal data) into produce responses and logs. The bound and the escaping hold regardless of which artifact produced the problem.
- **Bounded, deterministic lists.** Implementations sort by `(locator, code)` and then truncate to `maxProblems`. Because artifacts are semi-trusted, callers do not rely on that: the enforcer and the `SchemaConformanceException` constructor both `List.copyOf` and truncate defensively. The cap bounds what is **retained**, not peak allocation inside a validator (§1.4, §4.3).
- **`code`** is a token for logs and attribution (networknt `getCode()`; Avro `decode` / `trailing-garbage`; empty when absent). It is **never a metrics label**, because its cardinality is undefined.
- **`locator`**: JSON uses an RFC 6901 Pointer from networknt's `instanceLocation` (pin `~0`/`~1` escaping with tests); Avro uses `/`. It is opaque to the engine.
- **Never throws** for non-conformance. Because artifacts are semi-trusted, the enforcer maps `RuntimeException | StackOverflowError` from `problems()` to a permanent failure attributed to the member, as the client already does for compile.
- **`SchemaConformanceException extends PermanentTransformException`.** It carries the capped list and a joined message. It is deliberately **not** a `RegistryContentException`: the client's poison cache keys on that type, and a payload fault must never be typed as a registry fault. Otherwise a future path that validates inside the fetch callback would let one hostile record poison a schema id for `negativeCacheTtl`.
- **Not surfaced:** networknt `OutputFormat`, debug or annotation output.

### 1.8 `SchemaValidation` is deleted, not moved

The Avro and JSON halves become the artifacts' `problems()`, and the joint façade has no remaining home. The enforcer moves to `entry.compiledAs(SchemaConformance.class).problems(payload, options)`. It builds `options` at configure time:

- `avroMaxDecodedItems`, when configured, becomes `formatLimits["avro.maxDeclaredItems"]`.
- If `avroMaxDecodedItems` was **explicitly** set and no loaded compiler declares `avro.maxDeclaredItems`, configuration fails. A Proxy User bound can no longer become a silent no-op because the Avro module is missing or replaced.

Unknown raw types remain a permanent failure that names the type, now via `compiledAs` throwing (§1.2). An enforcer test pins this, since today's `default ->` arm is deleted.

**Scope change, recorded:** today any raw type other than AVRO/JSON fails permanently. Afterwards, any raw type whose artifact implements `SchemaConformance` is enforced, and enforcement is only as strict as that checker. This is accepted (plugins are semi-trusted, and the Proxy User owns the classpath). It is recorded in the enforcer's threat model and in #12.

---

## 2. Moves

| From (`manipulation-framing-confluent`) | To | Notes |
|---|---|---|
| `registry/SchemaCompiler`, `registry/SchemaEntry` | `manipulation-registry` | `int schemaId` → `SchemaId`; javadoc re-anchored |
| `registry/AvroSchemaCompiler` | `format-avro-generic` | artifact becomes `AvroSchemaConformance`; tests move |
| `registry/JsonSchemaCompiler` | `format-json-jackson2` | artifact becomes `JsonSchemaConformance`; tests move |
| `registry/exception/*` | `manipulation-registry` | unchanged semantics; ids become `SchemaId` |
| `validate/SchemaValidation` | **deleted** | walk + `ItemBudget` + `MAX_AVRO_DEPTH` + `DEFAULT_MAX_AVRO_ITEMS` and the bomb fixtures move with the Avro half; the wrong-kind `IllegalArgumentException` path dies |
| `framing/ConfluentFraming` | stays | `ContentId` minted at the fetch seam |
| main SL file (built-ins) | split | re-created per format module; the framing module ships none |
| test SL file (`BombCompiler`) | dropped | resolution tests pass compilers explicitly to `SchemaCompilers`; factory tests use a fake initialisation context |
| `package-info.java` files | move with their packages | re-anchored |

---

## 3. Compiler discovery, through the runtime's plugin registry

Discovery is the Kroxylicious runtime's job, and this plan does not duplicate it: there is no private `ServiceLoader` anywhere.

- Format modules ship `@Plugin(configType = Void.class)` compilers listed in `META-INF/services/…registry.SchemaCompiler`. The runtime discovers them exactly like any other plugin: its class loader, its once-per-interface load, its ambiguous-name handling.
- **`SchemaRegistryClientFactory.create(config, context)`** (#33) enumerates `context.pluginImplementationNames(SchemaCompiler.class)` and instantiates each through `context.pluginInstance(...)`. It de-duplicates by `Class`, because the runtime reports both the simple and the fully qualified name of each class. If two different classes share a simple name, the runtime drops that alias with a warning, but their fully qualified names remain, so both are still found.
- It hands the compilers to `SchemaCompilers` (§1.2), which builds an immutable case-insensitive `rawSchemaType → SchemaCompiler` map. **A duplicate raw type fails configuration**, naming both classes **and their code sources**. This reverses today's behaviour, where the built-ins win and service-loaded duplicates are silently dropped.
- **Startup log** of the resolved map: raw type → class → code source (jar).
- No compiler for a raw type ⇒ `SchemaEntry.unsupported(...)`, as today.
- **One compiler per raw type, in this plan.** Legitimate multi-compiler deployments (Jackson 2 and Jackson 3 side by side) and canonical format naming across registries are **#34**, deliberately deferred.
- **Obligations in the `SchemaCompiler` / `SchemaConformance` javadoc:** no I/O and no external resolution (NFR-SEC-01), bounded compile, bounded result, never throw for non-conformance, thread-safe.
- **Accepted risk:** a lone third-party compiler for a raw type, installed without the shipped module, replaces the shipped behaviour. It might, for example, resolve remote `$ref`s, or ignore `avro.maxDeclaredItems` (caught by §1.8's configure-time check only if it fails to declare the key). Plugins are semi-trusted and unsandboxed. The Proxy User mitigates by owning their classpath, assisted by the startup log. This is recorded in `manipulation-registry`'s threat model.
- Shading: add "never shade `META-INF/services/…SchemaCompiler`" to #24.

---

## 4. Notes and sharp edges

### 4.1 Artifact = compiler product = conformance checker
One object with two typed views: `compiledAs(SchemaConformance.class)` for callers, and the concrete type (`AvroSchemaConformance`) for codecs.

### 4.2 Failure mapping (unchanged)
Transport ⇒ `RegistryUnavailableException` (temporary). Content ⇒ `RegistryContentException` (permanent, poison-cached). Non-conformance ⇒ data, then `SchemaConformanceException` at the enforcer (permanent, never cached).

### 4.3 networknt mapping
`validate(JsonNode)` ⇒ `ValidationProblem(m.getCode(), rfc6901(m.getInstanceLocation()), m.getMessage())`, then sort and truncate. `failFast(true)` when `maxProblems == 1`. Annotation collection stays off. Pinned: `DisallowSchemaLoader` and `StreamReadConstraints`.

`maxEvaluationSteps`/`maxEvaluationDepth` exist only in networknt 3.x, which is built on Jackson 3, so they are unavailable here.

### 4.4 Avro conformance
Per call, the #15 walk runs, bounded by the item budget (`formatLimits["avro.maxDeclaredItems"]`, default 1,000,000, `0` disables) and `MAX_AVRO_DEPTH`. The outcomes:
- `IOException | RuntimeException` ⇒ `ValidationProblem("decode", "/", rootMessage(e))`;
- leftover bytes ⇒ `("trailing-garbage", "/", n + " trailing byte(s) after the value")`;
- otherwise an empty list.

A path-tracking locator is a future upgrade.

### 4.5 README, threat-model and requirement updates per step (AGENTS.md)
- **Step 1:** new `manipulation-registry/README.md`. Its threat model covers semi-trusted `SchemaCompiler`/`SchemaConformance` implementations and their unenforced obligations (accepted; mitigations: startup log, duplicate failure, `ValidationProblem` bounds, defensive truncation). Also: the `AGENTS.md` module list and the root README table.
- **Step 2:** `manipulation-framing-confluent/README.md` rewritten to the slimmed scope.
  - The **already-false** row "Avro: per-call `GenericDatumReader`" is corrected. Better, fix it ahead of this plan as a one-line fix PR.
  - FR-SR-07 becomes "schema types plug in as `SchemaCompiler` plugins, discovered by the proxy runtime; one compiler per raw type; duplicates fail startup", replacing "built-ins always win" (footnoted).
  - FR-SR-06 and NFR-SEC-01 evidence moves to `format-json-jackson2`. NFR-SEC-01 holds for shipped compilers; for third-party compilers it is a javadoc obligation, not enforced (footnoted).
- **Step 3:** `manipulation-format-json-jackson2/README.md`. Registry-served schemas become a new **untrusted** input, run inline on the calling thread when cached. New threat rows:
  - regex backtracking via `pattern`/`patternProperties`: **no mitigation** yet (#35);
  - combinator and recursive-`$ref` CPU: **no mitigation** (networknt 3.x only);
  - `uniqueItems`: hash-based, accepted;
  - peak validator memory: `StreamReadConstraints` + fail-fast; residual accepted by the Proxy User;
  - payload content in locators/messages: escaped and bounded; exposure recorded.
- **Step 4:** new `manipulation-format-avro-generic/README.md` (allocation-free walk, item budget); `AGENTS.md` list.
- **Step 5:** `manipulation-schema-registry/README.md`: the scope widening (§1.8), `formatLimits` plumbing and its configure-time key check, the `SchemaConformanceException` type, and FR-SR-01 reworded to "conforms per the raw type's `SchemaConformance`".
- **Step 6:** parent POM `modules`/`dependencyManagement`/properties, `docs/` module lists (`_modules/proc-installing.adoc`, `_modules/proc-codec-using-plugin.adoc`, `plugin-developer-guide.adoc`), and `docs/spi-compatibility.adoc` (new unfrozen packages).

---

## 5. Sequencing

Each step must be green:

1. `feat(registry): introduce manipulation-registry`. Covers `SchemaId`, `SchemaEntry`, exceptions, `SchemaConformance`, `ConformanceOptions`, `ValidationProblem`, `SchemaConformanceException`, `SchemaCompilers` (resolver over supplied compilers, code-source diagnostics), and tests.
2. `refactor(framing-confluent)!: move registry model to manipulation-registry`. Relocations, `ContentId` at the seam, client takes `SchemaCompilers`; `SchemaRegistryClientFactory` discovers compilers through the #33 context and logs the map; drop avro/networknt. Requires #33. The `!` is because `SchemaEntry`'s key type changes (#12 note).
3. `feat(format-json-jackson2): JSON schema compiler + conformance artifact`, including `StreamReadConstraints` and fail-fast.
4. `feat(format-avro-generic): new module with compiler + conformance`. This unblocks `2026-12-avro-codecs.md`.
5. `refactor: delete SchemaValidation; enforcer to compiledAs(SchemaConformance.class)`. Covers configure-time `ConformanceOptions` and the key check, defensive truncation, `RuntimeException | StackOverflowError` mapping, and the tests in §7.
6. `chore(docs)`: module lists, compatibility notes, #12 addenda (§6).
7. File follow-ups: the framing⇄registry config-time check; the Avro path-tracking locator; metrics codes (feeds #21). Already filed: #33, #34, #35.
8. Final PR: a new ADR superseding the parts of ADR 0016 this plan reverses. These are the schema model in `manipulation-registry`, validation in the format modules, `SchemaCompiler` duplicates failing startup, and format modules before a consumer. Add the `Status: Superseded by` line to ADR 0016, and delete this plan.

Steps 1→2 come before 3/4. Steps 3 and 4 are independent. Step 5 needs both.

---

## 6. Release-notes (#12) addenda

- New unfrozen modules `manipulation-registry` and `manipulation-format-avro-generic`.
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException` and `SchemaCompiler` carry `SchemaId`.
- Compilers are Kroxylicious plugins (`@Plugin`), discovered by the proxy runtime. A duplicate raw type now **fails startup** (it used to be dropped silently), and the resolved compilers are logged.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`; co-install the format modules.
- The enforcer's `avroMaxDecodedItems` keeps the same semantics and default. Setting it without an Avro compiler that honours it now fails configuration.
- The enforcer enforces any raw type whose artifact implements `SchemaConformance`; strictness is the installed checker's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded and control-character-escaped). By default one problem is reported per record (at most 10). The record fails with `SchemaConformanceException` (permanent; not a `RegistryContentException`).
- `ValidationProblem.code` is not a metrics label.

---

## 7. Acceptance criteria and explicitly not doing

Acceptance (each a test):
- the factory finds compilers only through the initialisation context (a fake context supplying a compiler is used; nothing else is); a compiler reported under both its simple and its fully qualified name is used once;
- duplicate raw type ⇒ startup failure naming both classes and code sources;
- unsupported raw type ⇒ permanent failure naming it (enforcer-level);
- `avroMaxDecodedItems` reaches the walk (enforcer-level bomb payload with a low bound);
- explicit `avroMaxDecodedItems` with no Avro compiler ⇒ configuration failure;
- negative `formatLimits` value ⇒ `IllegalArgumentException`;
- a throwing third-party `problems()` ⇒ attributed permanent failure;
- oversized or CR/LF-bearing `ValidationProblem` fields are truncated and escaped;
- `SchemaConformanceException` is not a `RegistryContentException`.

Not doing:
- No codecs (`2026-12-avro-codecs.md`).
- No `manipulation-framing-glue` / `-apicurio-v2`.
- No multi-compiler resolution or canonical format names (#34).
- No RE2J (#35).
- No configurable `StreamReadConstraints` (#20).
- No config-time framing⇄registry check.
- No verbosity knobs.
- No edits under `spi.*`.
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
7. `SchemaNotFoundException` moves in step 2.
8. There is one options channel with typed common knobs and namespaced `formatLimits`.
9. Avro conformance is the #15 walk, not a reader.

Threat-model review (PR #31, 2026-12-17):

10. `maxProblems` default is 1 with JSON fail-fast; ceiling 10. Peak memory is valued over drip-feeding; the residual is accepted.
11. `SchemaConformanceException` is a sibling of `RegistryContentException`, not a child.
12. `formatLimits`: negative values are rejected; keys are checked at configure time against loaded compilers.
13. `ValidationProblem` bounds and escapes its own fields; callers truncate defensively.
14. Discovery goes through the runtime's plugin registry via the #33 `ServiceFactory` context (a prerequisite), never a private `ServiceLoader`. Compilers are de-duplicated by class, with code-source diagnostics and a startup log. Replacing a compiler is accepted (the Proxy User owns the classpath). Multi-compiler resolution is #34.
15. The json-jackson2 untrusted-schema threats are recorded. RE2J is deferred to #35; `StreamReadConstraints` are pinned now.
16. The enforcer scope widening is recorded in its threat model and in #12.
17. The codecs are split out. Cross-registry tag confusion, the codec allocation bound, the codec cache bound and the `CodecTag` javadoc are handled in `2026-12-avro-codecs.md`.
