# Plan — Format-module extraction and payload-scope schema validation

**Status:** steps 1–10 implemented (`feat(spi): payload validation vocabulary…`, 8a6873d; `feat(schema-model): introduce manipulation-schema-model`, 24893d3; `refactor(framing-confluent)!: extract the registry model to manipulation-schema-model`, 2534ef4 — the Avro/JSON compilers and the Avro/JSON validation helpers moved to their format-module homes in transitional form because this step drops the framing module's `org.apache.avro` / networknt dependencies ahead of steps 5–6, which recast them in place; `manipulation-format-avro-generic` was created early, born compliant; `feat(schema-registry): filter-wide compiler wirings`, 3143e65 — ADR 0021's two-phase contract wired filter-wide on the named service: `compilerDefaults` on the factory's config, initialised exactly once at creation, held read-only by the client, exposed to steps; `feat(format-json-jackson2): JSON schema compiler + PayloadParser artifact` — the JSON compiler's artifact is `JsonSchemaParser`, one object owning strict parse and schema check on the one strict mapper shared with the codec (pinned `StreamReadConstraints`), networknt pinned to the latest 2.x, problem messages synthesized, the transitional `JsonValidation` deleted; `feat(format-avro-generic): new module with compiler + PayloadParser artifact` — the AVRO compiler's artifact is `AvroSchemaParser`, one object owning the allocation-free pre-flight walk (item budget, `MAX_AVRO_DEPTH`) and the materialising read, exposing the compiled `Schema` for the codec plan; typed `AvroSchemaCompilerConfig` (`preFlightWalk`, absent ⇒ on, unconditionally) with the two-phase contract and `formatLimitKeys()`; the transitional `AvroValidation` deleted, the record-scope enforcer's Avro path recast onto the artifact; `feat(schema-registry-validate): payload-scope validation plugin replaces the record-scope enforcer` — the record-scope `SchemaRegistryEnforce` was deleted, not recast: validation ships as the payload-scope `SchemaRegistryValidate` nested in `ApplyTo` — `Null` members pass reference-identical without inspection (tombstone default), zero-byte members fail with `SchemaConformanceException`, non-conformance maps to `SchemaConformanceException` (never registry content, never cached), framing read inline, reference-identical pass, `treeType` pin (unknown token ⇒ startup failure listing supported names; ambiguous ⇒ startup failure naming candidates; absent with more than one loaded compiler per raw type ⇒ startup failure naming candidates), filter-wide wirings consumed and translated to `formatLimits["avro.preFlightWalk"]`, configure-time `avro.maxDeclaredItems` key check, per-(id, flavor) poison cache unchanged); `feat(schema-registry-validate): per-step compilerDefaults override` — the step gains its own optional `compilerDefaults` block, a sibling of `service:`, the same `{plugin, config}` shape bound the same way at parse time; a step entry replaces the filter-wide entry for the same compiler wholesale (unrestated fields take the built-in defaults — no field merging); unnamed compilers keep the filter-wide wiring, other compilers' filter-wide wirings are untouched; each step-bound wiring is initialised exactly once per step scope before first use (`initialize(config)` → opaque, value-equal wiring token → `create(token)`) through the same shared two-phase path (`CompilerWirings`) as the filter-wide scope; two scopes binding identical configurations produce equal wiring tokens; unknown/duplicate/ambiguous/unbindable entries fail startup naming the entry and the loaded names (step scope); the effective Avro wiring — step binding if any, else filter-wide, else built-in default — is translated to `formatLimits["avro.preFlightWalk"]` at configure time); `docs(demo): replace the schema-registry-enforce demo with a payload-scope demonstration` — the record-scope-enforcer demo is retired; new `demo/schema-registry-validate/` (not a reactor module) demonstrates the payload-scope path end to end: KRaft + Confluent Schema Registry in Podman, in-process proxy, hand-framed client, one `ApplyTo` targeting `recordValue` nesting `SchemaRegistryValidate` (no gate — tombstones pass, the default); `manipulation-plugins` co-installed so the documented `Chain[FailOnNull, …]` fail-closed form binds; fully-qualified image names (Podman short-name resolution); operator-run with Podman — conformant records accepted, non-conformant and unframed rejected with `INVALID_RECORD` naming the step, tombstone passes; own README per AGENTS.md skeleton (gate one-liner, stale-`onAbsentMember` loud backstop)); `docs: pre-freeze SPI additions, registry-compiled parsers guide, module lists` (cbcccec) — module lists consistent (root README, install page, ref-packaging, upgrade playbook); the plugin-developer guide gains a 'Registry-compiled parsers' section; `docs/spi-compatibility.adoc` records both plans' pre-freeze SPI changes in one section (`[#pre-freeze-changes]`); `#12` addenda deliberately not posted — they land in the release session); step 12 filed — follow-up issues `#37` (framing⇄registry config-time check), `#38` (Avro path-tracking locator), `#39` (fused single-pass budgeted `DatumReader`), `#40` (non-gating validation benchmark), `#41` (tree-reuse via a held flavor codec), `#42` (metrics codes, feeds #21), `#43` (header-target validation); #34 rebased to canonical cross-registry format naming; step 11 (the ADR) landed 2026-12-21 — ADR 0023 (ADR 0018 superseded; ADR 0014/0016 superseded in part). Executes after `2026-12-payload-member-presence.md` (sealed `Payload`, `spi.payload.Result`, the gates, the `onAbsentMember` retirement — all consumed, not re-specified) and after ADR 0021 (#33 — `ServiceInitializationContext`, the enumerated-plugin pattern; `dev/adrs/0021-services-receive-an-initialization-context.md`). Avro **codecs** split out to `2026-12-avro-codecs.md`, which starts once step 6 lands; this plan creates `manipulation-format-avro-generic` with the compiler and parser artifact only. Builds on ADR 0014 and ADR 0016 (partially superseded here) and ADR 0017; **reopens/supersedes ADR 0018**.

**Why now:** `manipulation-framing-confluent` has exactly one consumer — the last cheap moment to move the format-specific parts out and to recast validation as a payload-scope plugin while doing so.

**Scope constraints.** SPI changes are **additions only** (owner decision); `manipulation-records` is untouched; `docs/spi-compatibility.adoc` records both plans' additions as pre-freeze additions (step 10).

---

## 1. End-state shape

### 1.1 Modules and dependency direction

```
manipulation-spi (SPI-covered; freeze not designated)
        ▲
manipulation-schema-model        ← NEW, unfrozen, no Kroxylicious dependency
        ▲              ▲                        ▲
framing-confluent      format-json-jackson2     format-avro-generic ← NEW
                       (gains compiler + parser)
```

- `manipulation-spi` gains `spi.payload.PayloadParser`, `ValidationProblem`, `ParseOptions`, `spi.error.SchemaConformanceException` (`Result` and the `Payload` cases come from the presence plan).
- `manipulation-schema-model` depends on `manipulation-spi` only. Format and framing modules depend on `manipulation-schema-model`; framing never depends on format. (A format module may depend on a framing module only for codec shells — the codec plan.)
- `manipulation-schema-registry` hosts the payload-scope validation plugin (§1.9); the record-scope enforcer is deleted.

### 1.2 New module: `manipulation-schema-model`

Unfrozen library, published with the project version, **not a plugin**. *The schema model a registry serves, below any framing family and above any format.* Package `io.github.tombentley.kroxylicious.manipulation.schema.model`:

| Type | Kind | Notes |
|---|---|---|
| `SchemaId` | interface (open) | Registry-id namespace; `String describe()`; records with cross-JVM value equality. §1.6. |
| `TreeType` | interface (open) | The *tree ecosystem* an artifact speaks (Avro/Protobuf have no usable top type; Jackson 2/3 differ); value equality is the contract; `String name()` — stable lower-case token (built-ins `jackson2`, `jackson3`, `avro-generic`, `avro-specific`, `protobuf-dynamic`, `protobuf-compiled`); singletons for scalars; parametric records (`AvroSpecific`, `ProtobufCompiled`; not config-selectable); third parties implement theirs; tokens never reference tree classes; token names unique across loaded compilers (§3). |
| `SchemaCompiler` | interface (Kroxylicious plugin) | `@Plugin(configType = …)`, SL-registered. `String rawSchemaType()` (case-insensitive), `TreeType treeType()`, `Object compile(SchemaId key, String schemaText)` — key for attribution; **failure contract unrestricted** (callers wrap, §4.2). `Set<String> formatLimitKeys()` (default empty). **Two-phase initialisation** (ADR 0021 — the contract is owned there): `CompilerInitialization initialize(Object boundConfig)` — cheap, pure, validating, no I/O; `SchemaCompiler create(CompilerInitialization)` — returns the compiling instance; the enumerated instance is never used for work. Obligations javadoc per §3. |
| `CompilerInitialization` | marker interface | Opaque, immutable, **value-equal** wiring identity for compiler + config; what a later wiring memoisation keys on (not implemented). Contract owned by ADR 0021; this module houses the type. |
| `SchemaEntry` | final class | Open container: `SchemaId schemaId()`, `String rawSchemaType()` (verbatim), per-flavor `TreeType → artifact` map (fetch time, §1.8); `compiledAs(Class<T>, TreeType)`. **Never null** — throws `RegistryContentException` (permanent). |
| `SchemaCompilers` | class | Pure resolver over a **supplied** collection: immutable case-insensitive `(rawSchemaType, TreeType) → SchemaCompiler` map; duplicates fail configuration naming both classes **and code sources**; token uniqueness enforced separately (§3). No discovery; no Kroxylicious dependency. |
| exceptions | moved | `schema.model.exception`: `RegistryContentException`, `RegistryUnavailableException`, `SchemaResolvingException`, `SchemaNotFoundException` (the last two now carry `SchemaId`). |

No `SchemaConformance` — the artifact is the `PayloadParser` (§1.7). Not here: framing, HTTP, caches, codecs, rule bodies.

### 1.3 `manipulation-framing-confluent`, slimmed

Keeps: `ConfluentFraming` (`Frame` keeps `int schemaId` — wire fidelity is non-negotiable), the client and cache (entries carry per-flavor compile outcomes, §1.8), the `ContentId(int)` record. Drops `org.apache.avro` and `com.networknt:json-schema-validator` (to the latest 2.x, §1.4); keeps `jackson-databind` `provided`. `SchemaRegistryClient` no longer loads compilers — its constructor takes the resolved `SchemaCompilers` (§3); it logs the resolved map at startup, per flavor.

### 1.4 `manipulation-format-json-jackson2`, extended

Gains `JsonSchemaCompiler` (moved; `@Plugin`, SL-registered, `treeType() = Jackson2`). Its artifact is a **`PayloadParser<JsonNode>`** — one object owning parse and schema check; no separate conformance class.

**networknt is the most recent 2.x, not 1.5.x** — the Jackson 2 / Java 8+ line (2.0.8 at writing; pin the latest 2.x at implementation; 3.x targets Jackson 3 / Java 17, out of scope). The root POM `json-schema-validator.version` (1.5.9) moves with it in step 5. The 2.x API, pinned so it is not relitigated:

- Errors arrive as `List<Error>`; codes are gone — `ValidationProblem.code` = `Error.getKeyword()`; `getInstanceLocation()` is a `NodePath` rendered as RFC 6901 by default; messages carry no location prefix. `JsonSchemaFactory` → `SchemaRegistry`; dialect detection is internal (absent `$schema` ⇒ 2020-12; unrecognised ⇒ compile fails); the default `SchemaLoader` never fetches remote resources (opt-in upstream) — the "no outbound requests" posture as a library default. `failFast` is per parse call on the execution context; configuration is per `SchemaRegistry`, never per schema; annotation collection off by default.

The artifact must:

1. **Strict parse** through a `JsonFactory` pinned with fixed `StreamReadConstraints` (`maxNestingDepth`, `maxStringLength`, `maxNumberLength`, `maxNameLength`, `maxDocumentLength`; values chosen and documented at implementation, pinned by tests; Proxy User configurability is #20). Strict UTF-8, one tolerated leading BOM, `FAIL_ON_TRAILING_TOKENS`, `FAIL_ON_READING_DUP_TREE_KEY`, `USE_BIG_DECIMAL_FOR_FLOATS`, 2020-12 default dialect (`SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)`), no remote `$ref`s — **one strict-mapper shared with `JsonCodec`'s parse path**, so codec and parser cannot drift.
2. **Validation** against the compiled `Schema`: `schema.validate(node, ctx -> ctx.setFailFast(options.maxProblems() == 1))` ⇒ `ValidationProblem(m.getKeyword(), m.getInstanceLocation().toString(), <synthesized message>)`; sort by `(locator, code)`; truncate to `maxProblems`. A parse failure is a `ValidationProblem("parse", "/", <synthesized message>)`. The message is **synthesized** — a static description of the failing constraint (e.g. "violates '" + keyword + "'") — never `m.getMessage()`: networknt's bundled templates embed payload content (the `discriminator.*.no_match_found` family embeds the payload's discriminator value; `additionalProperties`, `unevaluatedProperties`, `notAllowed`, `propertyNames` and `dependentRequired` embed the payload's property names), and PII in payloads must not reach logs or `recordErrors` (see §4.9). Schema-derived tokens (regex source, enum values) are likewise not relayed.

The artifact returns `Result.Value(node)` or `Result.Problems(≤ maxProblems, ≤ MAX_PROBLEMS, control-char-escaped)`; never throws for a bad payload; never produces `Result.Clear`. Nothing else is added; no `JsonSchemaConformance` class exists. New code in the module root package; transformations stay in their packages (ADR 0014). Do not redo the PR #15 rename.

### 1.5 `manipulation-format-avro-generic`, new (compiler and parser only)

`AvroSchemaCompiler` (moved). `@Plugin(configType = AvroSchemaCompilerConfig.class)`, SL-registered, `treeType() = AvroGeneric`, `formatLimitKeys() = {"avro.maxDeclaredItems", "avro.preFlightWalk"}`. `AvroSchemaCompilerConfig` (new record): `@JsonProperty Boolean preFlightWalk` (nullable); absent ⇒ **on, unconditionally**; the only off switch — an OOM opt-out for trusted, profiled deployments, never per-record, never field-merged (§4.7). Its artifact is a **`PayloadParser<Object>`** (the token, not the class, identifies the ecosystem) exposing the parsed `Schema` for the codec plan. `parse(buffer, options)` runs, in order:

**(a)** the allocation-free `BinaryDecoder` walk from #15 — bounded by `formatLimits["avro.maxDeclaredItems"]` (default 1,000,000, `0` disables) and `MAX_AVRO_DEPTH` (1024), discarding values, so nothing downstream can allocate proportionally to attacker-declared counts; **on by default**, resolved per scope at configure time (§4.5, §4.7), never per-record; leftover bytes ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s)")`; decode failure ⇒ `("decode", "/", "payload failed to decode")` — a static description, never `e.getMessage()` (§4.9; decoder text can embed lifted payload bytes). **(b)** the materialising read into `GenericRecord`/datum tree, bounded by the walk; `IOException | RuntimeException` maps to the same `("decode", "/", "payload failed to decode")` shape (static, §4.9). Either `Problems` (bounded) or `Value(root)`; `Clear` never produced.

The double-decode cost is accepted; a fused single-pass budgeted `DatumReader` is a filed follow-up. Locators stay `/` (path-tracking locator is a follow-up). `META-INF/services/…schema.model.SchemaCompiler` names `AvroSchemaCompiler`.

Dependencies: `manipulation-schema-model`, `manipulation-spi`, `org.apache.avro`. Package root `io.github.tombentley.kroxylicious.manipulation.format.avro.generic`.

### 1.6 `SchemaId`

```java
public interface SchemaId {
    /** Stable, printable description of the id's namespace and value — for logs and messages. */
    String describe();
    // Contract: immutable value types (records) with value equality that holds across JVMs.
}
```

| Family | Record | Wire |
|---|---|---|
| Confluent (and ccompat / native v3 defaults) | `ContentId(int)` | 4 |
| Apicurio ccompat, `globalId` mode | `GlobalId32(int)` | 4 |
| Apicurio v2 legacy (only if ever committed; ADR 0016) | `GlobalId64(long)` | 8 |
| AWS Glue | `GlueSchemaVersionId(UUID)` | 16 |

Equality semantics are the interface contract. Wire stays wire: `Frame` keeps `int schemaId`; ids are minted at the registry fetch seam, never per record; caches key on the wire primitive; `SchemaEntry` carries the typed id. Typed ids namespace the id *kind*, not the registry *instance* — two Confluent-family registries both mint `ContentId(7)`; cross-registry keying is the codec plan's. Rejected: `String` keys; generics; `long`. A framing⇄registry config-time check is a filed follow-up.

### 1.7 The SPI contract: one head operation, problems as data

New types in `manipulation-spi` (`Result` and the sealed `Payload` cases are the presence plan's — not recreated here):
```java
public interface PayloadParser<T> {
    /** Parses the buffer; never throws for a non-conforming payload; ≤ options.maxProblems()
     *  problems; a full list may mean more exist; never returns Result.Clear. */
    Result<T> parse(ByteBuffer buffer, ParseOptions options);
}

public record ValidationProblem(String code, String locator, String message) { }

public record ParseOptions(int maxProblems, Map<String, Long> formatLimits) {
    public static final int MAX_PROBLEMS = 10;              // absolute ceiling
    public static final ParseOptions DEFAULT = new ParseOptions(1, Map.of());
}
// spi.error: public final class SchemaConformanceException extends PermanentTransformException {}
//   — carries the capped, defensive-copy problem list + joined message
```

Decisions:

- **Validation *is* parsing** — "parse, don't validate" applied to the pipeline head; every subsequent stage is the existing `PayloadTransform`. The problem types live in the SPI because the vocabulary is shared by artifacts and plugin alike.
- **`ValidationProblem` bounds itself.** Rejects nulls; truncates `code`/`locator`/`message` to 64/256/512 (trailing `…`); escapes control chars (CR/LF) as `\uXXXX`. Escapes, never redacts — but see §4.9: artifacts **synthesize** messages (keyword + static description), so `code` and `message` carry no payload content by construction; the RFC 6901 `locator` (property names, never values) is the accepted residual, documented as a risk in the threat models. Callers defensive-truncate.
- **`maxProblems` defaults to 1**, clamped `1..MAX_PROBLEMS` (absolute). `formatLimits`: namespaced `long` keys, defensive-copied, unmodifiable; `0` disables; negatives rejected. Keys checked at configure time against `formatLimitKeys()`.
- **Bounded and deterministic:** sort by `(locator, code)`, truncate; the cap bounds retention, not peak validator allocation (§4.3). `code` is a token for logs/attribution — never a metrics label. `locator`: RFC 6901 (JSON) / `/` (Avro); opaque to the engine.
- **Never throws for non-conformance**, and is never typed as a registry fault: `SchemaConformanceException` is a **sibling** of `RegistryContentException` (permanent), so a payload fault cannot poison a registry id. Step attribution comes from the pipeline; messages carry the joined problems. `RuntimeException | StackOverflowError` from `parse()` still maps to a permanent, step-attributed failure (engineering control, §4.4). Parsers never produce `Clear`.

### 1.8 Fetch compiles all loaded flavors; the map is keyed `(rawType, TreeType)`

Compilation must never happen on a record thread. At fetch, the client compiles the schema text **once per loaded compiler for the raw type** (single-flavor deployments pay what they pay today); the entry carries the unmodifiable `TreeType → artifact` map. **Per-flavor outcomes live inside the entry**, not in a second cache key: a failed flavor is recorded as failed (the failure, wrapped as `RegistryContentException` per §4.2); its consumers get `RegistryContentException` naming the flavor at `compiledAs` — fail closed — while other flavors of the same id are served normally. The client caches the entry once, by id. Validation faults are never typed as registry content failures, so no record-time outcome poisons a schema id.

### 1.9 The record-scope enforcer is deleted; validation is a payload plugin

`SchemaRegistryEnforce` is **deleted** — not recast, not kept. Validation ships as a payload-scope plugin, `SchemaRegistryValidate`, configured in an `ApplyTo` step targeting `recordKey` and/or `recordValue`:

```yaml
services:
  - name: registry
    type: SchemaRegistryClientFactory
    config:
      url: https://kafka-schema-registry.example.com
      compilerDefaults:                     # optional; filter-wide compiler wirings — {plugin, config}
        - plugin: AvroSchemaCompiler
          config: { preFlightWalk: false }  # OOM opt-out — trusted, profiled deployments only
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
                  service: registry             # required; named SchemaRegistryClientFactory service
                  avroMaxDecodedItems: 1000000  # optional; default 1000000; 0 disables (→ formatLimits)
                  treeType: avro-generic        # optional; see below
                  compilerDefaults:              # optional; REPLACES filter-wide entries for the same
                    - plugin: AvroSchemaCompiler  #   compilers, wholesale; unrestated fields take built-ins
                      config: { preFlightWalk: true }
```

To fail tombstoned members (the old `onAbsentMember: fail`), prepend the presence plan's gate: `Chain[FailOnNull, SchemaRegistryValidate, …]`; the gate fails first, with its own attribution. See also §6 — the residual risk is a valid configuration that omits the gate.

- **Validation is observe-only.** Strips the framing inline; parses only the post-frame bytes; **returns the member payload reference-identical** on success — no copy, re-encode or write. On failure throws `SchemaConformanceException` (permanent). No `CodecTag` interaction.
- **Presence semantics.** `Null` members are returned reference-identical without inspection or framing (tombstones pass by default — the `skip` default reached by composition); `Empty` members are *validated* and fail (zero bytes is not conformant — fail-closed, decided here); the plugin never returns `Clear`.
- **`treeType`** is optional. Absent: the only loaded compiler for the raw type is used; more than one loaded ⇒ configure-time failure **naming the candidates** (the Proxy User names the flavor or removes one). Present: matched by `name()`; unknown ⇒ configuration failure listing supported names; ambiguous ⇒ configuration failure naming the candidate classes (§3).
- **`avroMaxDecodedItems`** (when set) becomes `formatLimits["avro.maxDeclaredItems"]`; set but no loaded Avro compiler declares the key ⇒ configuration fails. **Scope decision, recorded:** enforcement is only as strict as the installed `PayloadParser`; accepted (classpath plugins are trusted, presence plan P5) as scope, not a threat row.
- **Compiler wirings resolve per scope at configure time** (§4.7): built-in defaults < filter-wide < step; keyed by plugin implementation name; a narrower entry **replaces** the broader for that compiler **as a unit** — unrestated fields take built-in defaults, never broader values. Unnamed compilers keep the broader wiring; unknown name, duplicate or unbindable ⇒ startup failure naming the entry and the loaded names. The resolved wiring is what the parse call honours; the artifact stays wiring-neutral.
- **ParseOptions built at configure time**; defensive truncation at the call site regardless. Unknown raw types remain a permanent failure (via `compiledAs`).
- **ADR 0018 is reopened and superseded** (owner decision): no benchmark gate — the motivation dissolved once validation became a payload plugin; a non-gating benchmark is filed as a follow-up.
- **Migration hazard, restated.** A *valid* configuration without the gate passes tombstoned members silently — documented in #12 and the user guide; stale `onAbsentMember` keys fail binding (the loud backstop).
- **Follow-ups filed:** tree-reuse via a held flavor codec; header-target validation. This plan validates `recordKey`/`recordValue` only.

### 1.10 `SchemaValidation` is deleted, not moved

The Avro and JSON halves become the artifacts' `parse()` implementations. The joint façade has no home; the wrong-kind `IllegalArgumentException` path dies (unknown raw type ⇒ `compiledAs` throws; any other artifact class mismatch ⇒ same).

---

## 2. Moves

| From (`manipulation-framing-confluent`) | To | Notes |
|---|---|---|
| `registry/SchemaCompiler`, `registry/SchemaEntry` | `manipulation-schema-model` | `int schemaId` → `SchemaId`; `treeType()` added; javadoc re-anchored; `throws RegistryContentException` dropped (callers wrap, §4.2) |
| `registry/AvroSchemaCompiler` | `format-avro-generic` | artifact becomes `PayloadParser<Object>`; typed `AvroSchemaCompilerConfig`; tests move |
| `registry/JsonSchemaCompiler` | `format-json-jackson2` | artifact becomes `PayloadParser<JsonNode>`; tests move |
| `registry/exception/*` | `schema.model.exception` | unchanged semantics; ids become `SchemaId` |
| — (new) | `CompilerInitialization`; `AvroSchemaCompilerConfig` | steps 2/6; the enumerated-plugin pattern per #33 |
| — (new) | `spi.payload.PayloadParser`, `ValidationProblem`, `ParseOptions`; `spi.error.SchemaConformanceException` | step 1; `Result` is the presence plan's |
| `validate/SchemaValidation` | **deleted** | walk + `ItemBudget` + `MAX_AVRO_DEPTH` move with the Avro half |
| `SchemaRegistryEnforce` (manipulation-schema-registry) | **deleted** | replaced by `SchemaRegistryValidate` |
| `framing/ConfluentFraming` | stays | `ContentId` minted at the fetch seam |
| main SL file (built-ins) | split | re-created per format module; the framing module ships none |
| test SL file (`BombCompiler`) | dropped | resolution tests pass compilers explicitly; factory tests use a fake initialisation context |
| plugin README / FR rows / docs (enforcer) | rewritten | FR-SR-01 reworded to payload-plugin enforcement; migration notes (gates) in #12 and user guide |

---

## 3. Compiler discovery, through the runtime's plugin registry

Discovery is the Kroxylicious runtime's job; there is no private `ServiceLoader` anywhere.

- Format modules ship `@Plugin(configType = …)` compilers listed in `META-INF/services/…schema.model.SchemaCompiler`; the runtime discovers them like any plugin. No config is ever bound at the enumerated site.
- **`SchemaRegistryClientFactory.create(config, context)`** (#33) enumerates `context.pluginImplementationNames(SchemaCompiler.class)`, instantiates each via `context.pluginInstance(...)`, de-duplicates by `Class` (simple + FQN both reported).
- **Configuration reaches an enumerated compiler only through an enumerating site's bound block** — the KmsService pattern (#33). The registry service config carries the filter-wide `compilerDefaults`; the validation step config carries the per-pipeline one. The enumerator validates every entry names a loaded compiler (unknown ⇒ startup failure naming the entry and the loaded names), rejects duplicates, then calls `initialize` then `create` exactly once per wiring before first use, on the configuration thread. An enumerated compiler with no bound entry is used as-is; initialisation is not called — unconfigured deployments pay nothing.
- **Wirings are value-equal** (§4.7); the fetched artifact is wiring-neutral and shared per id; scope knobs ride `ParseOptions.formatLimits`.
- **Startup log**: raw type → token → class → code source, plus each wiring per scope (or `default`).
- The resolved compilers go to `SchemaCompilers` (§1.2); the immutable case-insensitive `(rawSchemaType, TreeType) → SchemaCompiler` map. **Duplicate (raw type, token) ⇒ configuration failure** naming both classes and code sources — same capability fails; Jackson 2 and Jackson 3 co-exist for `JSON`. **Token-name uniqueness is enforced separately:** two loaded compilers reporting the same `TreeType.name()` from different classes fail configuration naming both classes and code sources; a `treeType:` naming a shared token fails configuration listing the candidates.
- No compiler for a raw type ⇒ `SchemaEntry` carries an empty flavor map ⇒ `compiledAs` throws `RegistryContentException`; the plugin fails that member permanently, naming the raw type.
- **Obligations javadoc (`SchemaCompiler` / `PayloadParser`):** no I/O or external resolution (NFR-SEC-01), bounded compile, bounded result, thread-safe; split by side of the seam: `compile`'s failure contract unrestricted (the client wraps whatever it throws, §4.2); `parse` never throws for non-conformance; `initialize` cheap, pure, validating, value-equal token, no side effects; `create` never called with a foreign token.
- **Root accepted risk (stated once, never re-derived per module):** a lone third-party compiler replaces the shipped behaviour for its flavor. Classpath ownership is the project's top-level accepted risk (presence plan P5); the startup log, the duplicate-capability failure and the token-uniqueness failure remain as loud configuration-time checks. "Built-ins always win" does not return.
- Shading: add "never shade `META-INF/services/…SchemaCompiler`" to #24.

---

## 4. Sharp edges

### 4.1 Artifact = compiler product = the head parser

One object with two typed views: `compiledAs(PayloadParser.class, token)` at call sites, and the concrete type where the codec plan needs the raw `Schema`/compiled schema.

### 4.2 Failure mapping

Transport ⇒ `RegistryUnavailableException` (temporary). Content/compile ⇒ `RegistryContentException` (permanent, poison-cached **per (id, flavor)**, §1.8) — "compile" means: **the client wraps whatever `compile` throws**, regardless of type. Non-conformance ⇒ `Result.Problems`, then `SchemaConformanceException` (permanent, never cached). Resolution ambiguity ⇒ configure/startup failure, never a record-time path.

### 4.3 networknt

`maxEvaluationSteps`/`maxEvaluationDepth` exist only in networknt 3.x (the Jackson 3 line), unavailable here — 1.5.x was never a candidate. The fail-fast knob is per parse call on the execution context, not per schema; annotation collection stays off (2.x default). `MAX_PROBLEMS=10` bounds what is retained, not what networknt allocates transiently — residual accepted by the Proxy User; fail-fast default bounds it.

### 4.4 Artifacts are trusted classpath plugins

The plugin maps `RuntimeException | StackOverflowError` from `parse()` to a permanent failure attributed to the step — an engineering control with tests, not a threat-table entry; bugs are not adversaries. The same shape guards the fetch seam: the registry client maps `RuntimeException | StackOverflowError` from `compile()` to `RegistryContentException` (permanent, poison-cached per (id, flavor)) regardless of the failure type — the compile-side counterpart of the same control.

### 4.5 Avro parser: two passes, scope-configurable

Both passes run by default; the walk's toggle is resolved **per scope at configure time** (filter-wide on the registry service config, replaceable **wholesale per compiler** by the step's `compilerDefaults`) and carried as `formatLimits["avro.preFlightWalk"]` (`0` disables, `1`/absent ⇒ on) — never per-record. With the walk off, the budget guarantee is silently lost (reader errors become `decode` problems), so the default is unconditionally on and the toggle exists for trusted, profiled deployments only. The double-decode cost is accepted; a fused single-pass budgeted `DatumReader` is the follow-up.

### 4.6 Why the record-scope enforcer dies

Two validation paths means every bound, locator, escape and failure mapping is implemented twice, and drifts. Validation as an ordinary payload stage has nothing to benchmark against, reclaiming ADR 0018's premise. Deletion, plugin introduction, config migration and the threat-model widening land in one step (step 7).

### 4.7 Compiler configuration: scopes, wirings, whole-config replacement

Prior art: `RecordEncryption` binds its KMS through its own YAML block (`kms:` + `kmsConfig:`), resolved at the enumerating site and initialised before use. Compilers are the same shape, with two phases so the wiring is a value, not a mutated singleton.

**Scope hierarchy (narrower wins, wholesale):** built-in defaults < filter-wide < step. Resolution is keyed by plugin implementation name; a narrower entry replaces the broader entry for that compiler **as a unit** — unrestated fields take built-in defaults, never broader values (no field merging). Unnamed compilers keep the broader wiring; `ApplyTo`'s contract is unchanged.

**Two phases, wired as a value.** The two-phase contract (`initialize`/`create`), the opacity and **value-equality** of `CompilerInitialization`, the "enumerated instance never used for work" rule and the value-equal-token property that later enables wiring memoisation are **owned by ADR 0021** — this plan only instantiates the contract for `SchemaCompiler` and references it rather than re-specifying it. Phase 1 (`initialize`) is cheap, pure, validating — fails startup on bad config. Phase 2 (`create`) returns the compiling instance; may be paid at scope configure time. Neither deferral nor memoisation is implemented.

**Shape 2 for the bounds.** The artifact is wiring-neutral, **shared** per (id, flavor); the resolved knobs ride the parse call — the step translates its wiring to `formatLimits` at configure time; `ParseOptions` carries only `maxProblems` and namespaced `long` keys. No configuration reaches `parse()` except through that channel.

**Channel.** The registry service resolves the filter-wide wirings at `create`, holds them read-only, and exposes them to steps (e.g. `SchemaRegistryClient.compilerWiring(String pluginName)`); the step resolves its own block on top, same-named entries replacing wholesale. No new `PayloadInitializationContext` member; no `ApplyTo` change.

Explicitly rejected: binding at the enumerated site; a mutating `config(C)` on the provider singleton (last-write-wins); a hand-bound `Map<String,Object>`; a closed record of known compilers; field-level merging; per-record compiler knobs.

### 4.8 README / threat-model updates per step (AGENTS.md)

Every step updates its module READMEs in the same change (AGENTS.md skeleton, as reworded by the presence plan — trusted/untrusted, no semi-trusted tier). Threat tables carry **untrusted-input rows only** (registry/responses/schema text/payload bytes); engineering controls and the classpath-ownership accepted risk are stated under Architecture and decisions, not as threat rows. Per step:

- **1:** spi README — FR-SPI-02/05 evidence extended; locators opaque in `package-info.java`; the bounded, escaped, **unredacted** problem fragments documented as a risk, with synthesized messages and the locator as the documented residual (§4.9).
- **2:** new schema-model README; root README + `AGENTS.md` module lists; rows: compile-time exhaustion from hostile registry content (**no mitigation** beyond executor isolation and per-(id, flavor) cache isolation; startup-logged); pre-truncation validator peak (no mitigation; fail-fast default); cross-registry `ContentId` confusion (no mitigation here; codec plan).
- **3:** confluent framing README rewritten to slimmed scope; FR-SR-07 reworded (compiler plugins keyed by (raw type, tree type); identical-capability duplicates fail startup); the "built-ins win" row **deleted, not reworded**; poison-cache row becomes per-(id, flavor); NFR-SEC-01 evidence moves to format modules.
- **4:** schema-registry README — filter-wide `compilerDefaults` docs; factory javadoc (creation-time validation; exactly-once initialisation; read-only hold; startup log); FR-SR-07 gains the wirings clause. No new rows.
- **5:** json-jackson2 README — new untrusted input (registry-served schemas, inline when cached): regex backtracking via `pattern` — no mitigation yet (#35); combinator / recursive-`$ref` CPU — no mitigation; `uniqueItems` hash-based, accepted; peak memory (`StreamReadConstraints` + fail-fast) — residual accepted; pre-truncation problem list — no mitigation; message content — synthesized from keyword + static description, never networknt's bundle text (§4.9); locators — RFC 6901 property names, bounded, escaped, the documented residual.
- **6:** new avro-generic README; rows: attacker-declared repetition vs heap (allocation-free walk + `avro.maxDeclaredItems` + `MAX_AVRO_DEPTH` before any materialising allocation — the mitigation); hostile compiled-schema compile cost — no mitigation (executor isolation); trailing garbage — rejected; message content — static descriptions (`"payload failed to decode"`, trailing-garbage count), never decoder `getMessage()` (§4.9). Architecture records the walk-off toggle (OOM opt-out, default on), two-pass cost, locators `/`, `StackOverflowError` mapping (§4.4).
- **7:** schema-registry README rewritten for the payload plugin (presence semantics, `formatLimits` plumbing + configure-time key check, wirings consumed from the service's hold, `SchemaConformanceException`, FR-SR-01); architecture records the reference-identical pass, **scope widening** (accepted), `treeType` ambiguity failure, and the message-content rule: `recordErrors` carries keyword + bounded, escaped locator only (§4.9); user guide + example rewritten (gate form); migration hazard restated (#12). Old enforcer tests adapted, not copied.
- **8:** schema-registry README — per-step `compilerDefaults`: scope hierarchy, wholesale replacement, no field merging, startup failures; two-scope resolution tests.
- **9:** new `demo/schema-registry-validate/` README — not an API; requirements section describes what it demonstrates (payload-scope validation with the tombstone pass-through default end to end); `demo/schema-registry-enforce/` retired (it demonstrated the deleted `SchemaRegistryEnforce`); root/`AGENTS.md`/`docs/` module lists name the new demo.
- **10:** parent POM, `docs/` lists (`plugin-developer-guide.adoc` gains a "registry-compiled parsers" section), `docs/spi-compatibility.adoc` records both plans' additions as one pre-freeze section.

### 4.9 Payload content never reaches failure messages

Owner decision (2026-12-18). Bounded and escaped is not redacted: a failure message can surface in proxy logs and — on produce flows under `respond` — in the `recordErrors` bytes returned to the producing client. Payload bytes are untrusted input and can carry PII; neither sink may carry it.

- **Artifacts synthesize problem messages.** `ValidationProblem.code` is the failing keyword (schema vocabulary); `ValidationProblem.locator` is the RFC 6901 path — the one irreducible payload-derived component (property names, never values), bounded and escaped; `ValidationProblem.message` is a static, per-constraint description ("violates 'pattern'") with **no payload content and no schema text**. Validators' own message text is never relayed — networknt's bundled `jsv-messages` embeds payload values (`discriminator.*.no_match_found`) and payload property names (`additionalProperties`, `unevaluatedProperties`, `notAllowed`, `propertyNames`, `dependentRequired`); Avro decoder exceptions can embed lifted byte content/positions. The same rule applies to `parse` problems: a static description, never the decoder's text.
- **`SchemaConformanceException` messages are then clean by construction** (joined keyword + locator descriptions), which is what travels to logs and `recordErrors`.
- **Residual risk, documented in the threat models:** property names in RFC 6901 locators (bounded 256, escaped; schema-stable names only in well-formed payloads — dynamic PII-keyed maps are the pathological case); the bytes of the raw payload never appear. This is accepted and recorded as a risk row (manipulation-spi, manipulation-format-json-jackson2, manipulation-format-avro-generic, manipulation-schema-registry READMEs, and the plugin-developer guide's "What a failure message may not contain"), not re-derived per module.
- **Codec messages are the same class of bug and stay the codec plan's problem** (out of scope here): `JsonCodec` today relays Jackson's `getOriginalMessage()` (embeds literal token values). Recorded so the Avro-codecs plan handles its codec messages the same way.

---

## 5. Sequencing

Each step must be green. **Exit gate:** the criteria listed under a step are that step's definition of done — each is a test unless marked otherwise; a step is not landed until its gate passes. (The acceptance criteria are relocated here from §7; §7 now carries only the not-doing list.) Steps 1→2 ordered; 3 needs 2; 4 needs 3; 5 and 6 need only 2 and are independent of each other, 3 and 4; 7 needs 4, 5 and 6; 8 needs 7; 9 needs 7; 10 needs 8 and 9; 11 needs everything. Steps are sized for one session; each keeps its bookkeeping ride-along.

1. `feat(spi): payload validation vocabulary — PayloadParser, ValidationProblem, ParseOptions, SchemaConformanceException`. Additions only to `manipulation-spi`, on top of the presence plan's step 1. Owns: `ValidationProblem` bounds/escaping; `ParseOptions` clamp/rejection; `PayloadParser`; `SchemaConformanceException`. `package-info` + READMEs in the same change.
   Exit gate:
   - `ValidationProblem` truncates `code`/`locator`/`message` and escapes CR/LF/control chars; rejects nulls.
   - `ParseOptions` clamps `maxProblems` to `1..10` and rejects negatives; `formatLimits` are defensive-copied and unmodifiable, `0` disables, negatives rejected.
   - `Result` exercised from the parser side (`Problems` truncates/rejects empty, `Value` rejects null root).
   - `SchemaConformanceException` carries the capped, defensive-copy problem list and a joined message.
   - `Clear` is never produced anywhere in this plan's modules (the artifacts and the plugin re-assert in their own gates).
2. `feat(schema-model): introduce manipulation-schema-model`. `SchemaId`, `TreeType` (+ built-ins), `SchemaEntry` (flavor map; `compiledAs(Class, TreeType)`), `SchemaCompilers` (code-source diagnostics), exceptions, tests.
   Exit gate:
   - `SchemaEntry.compiledAs` with no artifact for the requested `TreeType` throws `RegistryContentException` naming the raw type (fail closed); a populated flavor map returns the artifact.
   - Two compilers, same raw type, different `TreeType`s: both load and resolve (`SchemaCompilers`); duplicate `(rawType, token)` ⇒ failure naming both classes and code sources; two loaded compilers reporting the same `TreeType.name()` ⇒ failure naming both classes and code sources (token uniqueness, enforced separately from capability duplicates).
   - `SchemaCompiler` declares no registry failure type — `compile` has no `throws` clause (its failure contract is unrestricted; the client wraps, step 3).
3. `refactor(framing-confluent)!: extract the registry model to manipulation-schema-model`. Relocations; `ContentId` minted at the fetch seam; `Frame` keeps `int`; the client takes `SchemaCompilers` — per-flavor eager compile at fetch (§1.8), per-(id, flavor) poison cache; the factory enumerates through the #33 context (de-duplicated by `Class`) and logs the resolved map; avro/networknt dropped. (The `!`: `SchemaEntry`'s key/lookup change.) No `compilerDefaults` yet — step 4.
   Exit gate:
   - The factory finds compilers only through the initialisation context (fake context); a compiler reported under both simple and fully qualified names is used once; the enumerated set feeds `SchemaCompilers`, so a duplicate capability fails creation (startup) naming both classes and code sources.
   - Fetch compiles once per loaded compiler for the raw type; the entry carries the per-flavor outcomes; a failed flavor's consumers get `RegistryContentException` naming the flavor at `compiledAs` while other flavors of the same id are served normally; the client caches the entry once, by id.
   - A `compile()` throwing any type ⇒ `RegistryContentException` naming the flavor, poison-cached per (id, flavor) (a re-fetch serves the cached failure without recompiling).
   - Startup log emits raw type → token → class → code source (captured logger or documented seam).
4. `feat(schema-registry): filter-wide compiler wirings — compilerDefaults on the registry named service`. Optional `{plugin, config}` `compilerDefaults` list (`@PluginImplName(SchemaCompiler.class)` + `@PluginImplConfig(implNameProperty = "plugin")`, strictly bound at parse time); at creation the factory validates entries (unknown name or duplicate ⇒ startup failure naming entry and loaded names; unbindable config fails at binding), calls `initialize` then `create` exactly once per wiring before first use, holds wirings read-only, exposes them to steps (`SchemaRegistryClient.compilerWiring(String pluginName)` or equivalent), logs each (or `default`). Unbound compilers used as-is. Tests use a fake initialisation context.
   Exit gate:
   - Filter-wide `compilerDefaults` are strictly bound at parse time: unloaded name / duplicate entry / unbindable config (unknown key) ⇒ startup failure naming the entry and the loaded names.
   - A bound wiring is initialised (`initialize` then `create`) exactly once before first use; an enumerated plugin with no bound entry is used as-is — initialisation is not called.
   - Wirings are held read-only and exposed to steps (`SchemaRegistryClient.compilerWiring(String)` or equivalent); the log emits each wiring per scope (or `default`).
5. `feat(format-json-jackson2): JSON schema compiler + PayloadParser artifact` — strict mapper shared with the codec, `StreamReadConstraints`, fail-fast, the root POM `json-schema-validator.version` bump 1.5.9 → latest 2.x (§1.4).
   Exit gate:
   - A conforming member yields `Result.Value(node)`; a schema-invalid member yields `Result.Problems` — problem codes from the failing keyword, locators RFC 6901, messages synthesized without payload content (no networknt message text relayed; §4.9), ≤ `maxProblems`, sorted by `(locator, code)`; `maxProblems == 1` ⇒ fail-fast (a single problem).
   - A strict-parse violation (trailing tokens, duplicate object keys, non-strict UTF-8) yields `ValidationProblem("parse", "/", …)` with a static message (no decoder text); the artifact never throws for a bad payload and never produces `Clear`.
   - Absent `$schema` ⇒ 2020-12 default dialect; an unrecognised `$schema` ⇒ compilation fails (surfaced through the client's wrap, §4.2/§4.3).
6. `feat(format-avro-generic): new module with compiler + PayloadParser artifact` (pre-flight walk; item budget; `MAX_AVRO_DEPTH`; trailing-garbage rule; typed `AvroSchemaCompilerConfig` with the two-phase contract). Unblocks `2026-12-avro-codecs.md`.
   Exit gate:
   - A conforming datum yields `Result.Value(root)` and exposes the parsed `Schema` (the typed view the codec plan consumes).
   - An attacker-declared over-budget payload (plugin-level bomb, low `avro.maxDeclaredItems` via `formatLimits`) terminates in bounded `Problems` with no allocation proportional to the declared counts; nesting past `MAX_AVRO_DEPTH` is rejected the same way.
   - Trailing bytes after the datum ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s)")`; an undecodable datum ⇒ `("decode", "/", "payload failed to decode")` (static; no decoder text, §4.9); neither path throws nor produces `Clear`.
7. `feat(schema-registry-validate): payload-scope validation plugin replaces the record-scope enforcer`. Configure-time `ParseOptions` + key check (`avro.maxDeclaredItems` against loaded compilers' `formatLimitKeys()`); framing read inline; `SchemaConformanceException` mapping; reference-identical pass (incl. `Null` pass-through); `Empty`-members-fail; `treeType` selection and ambiguity failure; consumes the filter-wide wirings (step 4), translated to `formatLimits` (`avro.preFlightWalk`) at configure time; deletion of `SchemaRegistryEnforce`; FR-SR README rework; user-guide migration snippet (gates; loud backstop = binding failure on retired keys).
   Exit gate:
   - `Null` member returned reference-identical by `SchemaRegistryValidate` without parsing/framing; `Empty` member fails with `SchemaConformanceException` (zero bytes is not conformant).
   - `Chain[FailOnNull, SchemaRegistryValidate, …]` fails a `Null` member permanently naming the gate; the framing check never runs (integration via test plugins).
   - Unsupported raw type ⇒ permanent failure naming it; explicit `avroMaxDecodedItems` with no loaded Avro compiler declaring the key ⇒ configuration failure; `avroMaxDecodedItems` reaches the item budget (plugin-level bomb payload, low bound).
   - A throwing `parse()` ⇒ attributed permanent failure (the plugin maps `RuntimeException | StackOverflowError`).
   - A non-conforming member fails with `SchemaConformanceException` (not a `RegistryContentException`), carrying the capped problem list; a conforming member is returned reference-identical; a non-Confluent-framed member ⇒ permanent failure naming the framing expectation; `key` and `value` validated independently through separate `ApplyTo` blocks.
   - `treeType` selection: absent and exactly one loaded compiler for the raw type ⇒ used; absent with more than one loaded ⇒ configure-time failure naming the candidates; present and unknown ⇒ configuration failure listing supported names; present naming a shared token ⇒ configuration failure listing candidates.
   - `avro.preFlightWalk` reaches the artifact through `formatLimits`; the default-on walk fires when nothing is configured; filter-wide `preFlightWalk: false` (step 4) turns the walk off for scopes that bind nothing.
8. `feat(schema-registry-validate): per-step compilerDefaults override`. The step gains its own optional `compilerDefaults` block, a sibling of `service:` — same-named entries replace the filter-wide entry **wholesale**; unrestated fields take built-in defaults; unnamed compilers keep the broader wiring; `avro.preFlightWalk` translated to `formatLimits` at configure time; unknown/duplicate/unbindable ⇒ startup failure; two-scope resolution tests.
   Exit gate:
   - A step binding `compilerDefaults` for `AvroSchemaCompiler` replaces the filter-wide entry wholesale — an unrestated field takes the built-in default, never the filter-wide value (no field-level merging).
   - An unnamed compiler keeps the filter-wide wiring; other compilers' filter-wide wirings are untouched.
   - Unloaded name / duplicate entry / unbindable config / unknown key ⇒ startup failure naming the entry and the loaded names (step scope).
   - A bound wiring is initialised (`initialize` then `create`) exactly once per step scope before first use; two scopes binding identical configs produce equal wiring tokens; the step's `avro.preFlightWalk` is translated to `formatLimits` at configure time.
9. `docs(demo): replace the schema-registry-enforce demo with a payload-scope demonstration`. New self-contained, not-a-reactor `demo/schema-registry-validate/` (same shape as `demo/schema-registry-enforce/`): KRaft + Confluent Schema Registry in Podman, in-process proxy, client producing through the proxy, `proxy-config.yaml` with one `RecordManipulation` filter declaring a named `SchemaRegistryClientFactory` service and one `ApplyTo` targeting `recordValue` whose step is `SchemaRegistryValidate` (no gate — tombstones pass, the default), printing accept/reject per record and showing a tombstone passing through. **Retire `demo/schema-registry-enforce/`** (it demonstrates `SchemaRegistryEnforce`, deleted in step 7, and its `recordMembers`/`onAbsentMember` config fails binding after the presence plan). Own README per AGENTS.md (not an API; demonstrates the payload-scope validation path with the pass-through default, plus the one-line gate form for fail-closed on nulls; FR-SR-01/ERR-03 evidence). Podman is not available in CI — this demo has never been run in CI; it is verified manually by an operator with Podman, as the old demo was.
   Exit gate (not a CI test — marked otherwise):
   - One operator run with Podman captures output showing: conformant record accepted; non-conformant rejected with `INVALID_RECORD`; unframed rejected; tombstone passes (the demo configures no gate — the default pass-through), and the README documents the one-line change to `Chain[FailOnNull, SchemaRegistryValidate, …]` that makes tombstones fail instead, plus the stale-`onAbsentMember` loud backstop.
   - `demo/schema-registry-enforce/` is deleted in the same change; no remaining reference to it outside append-only ADRs and git history (grep clean for `schema-registry-enforce` in `docs/`, `AGENTS.md`, module lists, `demo/`).
   - New demo carries its README (AGENTS.md skeleton) and is named in the `AGENTS.md`/root/`docs/` module lists.
10. `chore(docs)`: module lists, compatibility notes (SPI additions recorded with the presence plan's, one section), #12 addenda (§6). No test gate — the diff is the gate: module lists, the pre-freeze SPI-additions section in `docs/spi-compatibility.adoc`, and the §6 release-note addenda present and consistent.
11. Final PR: the ADR (§8). **Done 2026-12-21** — ADR 0023; `Status: Superseded by 0023` added to ADR 0018; `Status: Superseded in part by 0022` added to ADR 0010 (the presence plan's supersession), and `Status: Superseded in part by 0023` to ADR 0014 (flavour coexistence per token) and ADR 0016 (duplicates, format-before-consumer). No ADR index exists in this repository — the Status-line amendments are the record. **This plan is deleted in the final PR** (with the presence plan), after PR #31 lands. No test gate — the diff is the gate: the four ADRs carry their (partial-)supersession statuses.
12. File follow-ups: framing⇄registry config-time check; Avro path-tracking locator; fused single-pass budgeted `DatumReader`; tree-reuse in the validation plugin via a held codec; non-gating validation benchmark; metrics codes (feeds #21); canonical cross-registry format naming (rebase of #34); header-target validation. Already filed: #33, #34 (rebased), #35. No test gate — the follow-up issues are filed.

---

## 6. Release-notes (#12) addenda

- **New unfrozen modules:** `manipulation-schema-model`, `manipulation-format-avro-generic`.
- **SPI additions (breaking only in addition):** `spi.payload.PayloadParser`, `ValidationProblem`, `ParseOptions`; new permanent exception `spi.error.SchemaConformanceException`. No existing type changed. (The presence plan's breaking changes are recorded there, not repeated.)
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException`, `SchemaCompiler` carry `SchemaId`/`TreeType`; `SchemaCompiler` gains the two-phase contract (`initialize(Object)`/`create(CompilerInitialization)`); `CompilerInitialization` joins schema-model (opaque, value-equal). Unbound-classpath deployments are unaffected. `compile` no longer declares `throws RegistryContentException` — the failure contract is unrestricted.
- **Breaking (plugin replacement):** `SchemaRegistryEnforce` (record scope) is **removed**; validation is `SchemaRegistryValidate` (payload scope) inside `ApplyTo` on `recordKey`/`recordValue`. `recordMembers`/`onAbsentMember` do not exist. `Null` members pass by default (reference-identical); `Empty` members fail (`SchemaConformanceException`); the plugin never returns `Clear`. **Migration hazard, explicitly:** a *valid* configuration with no `FailOnNull` gate passes tombstoned members silently; `onAbsentMember: fail` ⇒ `Chain[FailOnNull, …]`; header `onAbsentMember: clear` ⇒ `Chain[RemoveMemberOnNull, …]`.
- **Compiler configuration (new):** `AvroSchemaCompiler` is `@Plugin(configType = AvroSchemaCompilerConfig.class)` — typed record; `preFlightWalk` defaults **on, unconditionally** (OOM opt-out). Configuration binds at the enumerating site via `compilerDefaults` `{plugin, config}` lists (strict; open in the formats): filter-wide on the registry service config; per-pipeline on the step (sibling of `service:`); each entry **replaces** the filter-wide entry **wholesale**; unnamed compilers keep the broader wiring; unknown/duplicate/unbindable ⇒ startup failure. Unconfigured deployments pay nothing. Configure-time knobs ride `ParseOptions.formatLimits` (`avro.preFlightWalk`; absent ⇒ on).
- Compilers are Kroxylicious plugins discovered by the runtime. Identical (raw type, tree type) capability **fails startup**; different ecosystems co-exist; the resolved map is logged; **token names are unique across loaded compilers**; a lone third-party compiler replaces the shipped one for its flavor (startup-logged only; "built-ins always win" is gone).
- **Pin:** `com.networknt:json-schema-validator` moves 1.5.9 → latest 2.x (Jackson 2 / Java 8+; 2.0.8 at writing). The 3.x line (Jackson 3 / Java 17) is not adopted. Knock-ons: no error codes (`ValidationProblem.code` = `Error.getKeyword()`); messages carry no location prefix; `JsonSchemaFactory` → `SchemaRegistry`; dialect auto-detected (absent ⇒ 2020-12); remote `$ref`s remain off (now the library default); `failFast` per parse call.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`; co-install the format modules.
- Explicit `avroMaxDecodedItems` without an honouring Avro compiler fails configuration. Any raw type whose compiled artifact is a `PayloadParser` is enforced; strictness is the installed parser's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded, control-escaped); by default one problem per member (at most 10); the member fails with `SchemaConformanceException` (permanent; not a `RegistryContentException`). `ValidationProblem.code` is not a metrics label.
- **Failure messages carry no payload content (owner policy):** artifacts synthesize `ValidationProblem.message` from the failing constraint (static description, never the validator's/decoder's message text — networknt's bundle embeds payload values and property names); `code` is the keyword token; the RFC 6901 `locator` (property names, bounded, escaped) is the accepted residual. `recordErrors` and logs carry keyword + bounded, escaped locator — never values. See the plugin-developer guide, "What a failure message may not contain".

---

## 7. Not doing

The acceptance criteria live with their steps in §5 — each step's exit gate. This section records only the exclusions.

No codecs (`2026-12-avro-codecs.md`); no fused single-pass `DatumReader`; no glue/Apicurio framing modules; no canonical format naming (#34, rebased); no RE2J (#35); no configurable `StreamReadConstraints` (#20); configure-time scope resolution only — `ParseOptions` carries `maxProblems` and `formatLimits` and nothing else, no per-record compiler knobs; no field-level merging of compiler configs across scopes; no wiring memoisation or deferred creation (the value-equal token enables both; later); no networknt 3.x, no 1.5.x; no config-time framing⇄registry check; no verbosity knobs; no `PayloadCodec` convergence onto `Result`; no lazily compiled flavor artifacts; no SPI type changes beyond this plan's additions (or the presence plan's fences); no presence-policy rework (owned by the presence plan); the plugin never returns `Clear` and never creates, rewrites or deletes a member on any path; no header-target validation (follow-up); no new `Chain` rule; no wire-contract change; Apicurio stays configuration-only.

---

## 8. The ADR this plan suggests

**Written 2026-12-21 as `dev/adrs/0023-payload-scope-schema-validation.md`.** One, and only it — everything else here is design recorded in javadoc and module READMEs, not ADR material.

**"Payload-scope schema validation supersedes record-scope enforcement"** (step 11; `Status: Superseded by` added to ADR 0018; ADR index line). Architectural content: validation belongs in the payload pipeline as an ordinary stage (not a bespoke record-scope enforcer); the one head operation, `spi.payload.PayloadParser.parse` with the sealed `Value | Problems | Clear` vocabulary, is the SPI currency for parse-and-check (as shaped by the presence plan, whose ADR covers the sealed cases); compilers resolve to artifacts token-keyed by `(rawSchemaType, TreeType)`, identical capability duplicates failing at startup — the extension-point discipline for schema-backed stages; the record-scope enforcer is deleted. Small status-line supersessions on ADR 0014 (flavour coexistence per token) and ADR 0016 (duplicate-capability and format-before-consumer reversals) ride along; they are not separate ADRs.
