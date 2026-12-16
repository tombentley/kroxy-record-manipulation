# Plan — Format-module extraction from `manipulation-framing-confluent`

**Status:** proposed; nothing implemented. PR #15 (the combined SPI + schema-registry-enforcer PR, `spi+validation` → `main`) merged 2026-12-16 (`cad74c5`); this plan is ready to execute against `main`. Sits alongside — does not edit — `2026-12-post-merge-mop-up.md` (the record) and `2026-12-spi-redesign.md` (its S7/F1/F2 recipe — the binding codec-packaging guidance). Tracks the reversed decision of *"no format modules before a consumer exists"*: `manipulation-format-avro-generic` is to be built **before** any Avro-specific transformation exists.

**Governing constraint:** the freezing release has not been designated — the SPIs are in flux (see `docs/spi-compatibility.adoc`; the parent POM carries the same statement). Everything here is unfrozen-module work and lands **before any freezing release is designated**; the relocation is free today and merely painful later. Anything that would touch the SPI-covered modules (`manipulation-records`, `manipulation-spi`) is out of scope by definition — this plan never does.

**Why now:** PR #15 merged `manipulation-framing-confluent` into `main` with zero in-`main` consumers beyond the schema-registry enforcer (compiled against it). Moving the format-specific parts out now — before `#16` (enforcer recast + benchmarks) consumes the Avro codec — is the last cheap moment.

---

## 1. End-state shape

### 1.1 Modules and dependency direction

```
manipulation-spi (SPI-covered; freeze not designated)
        ▲
manipulation-registry        ← NEW, unfrozen, no Kroxylicious dependency
        ▲                    ▲
manipulation-framing-confluent │
        ▲                        │
        └─────── manipulation-format-avro-generic   ← NEW
        ┌────────────────────────┘
        manipulation-format-json-jackson2  (gains compiler + conformance)
```

Rules:

- `manipulation-registry` depends on `manipulation-spi` **only** (for the failure model: `PermanentTransformException` / `TemporaryTransformException`). It knows nothing about framings, encodings, Jackson or Avro at compile time.
- Format modules and framing modules depend on `manipulation-registry`. Framing modules never depend on format modules; format modules depend on *framing* modules only for the concrete (framing × encoding) codec shells — never the reverse.
- Dependency direction is fixed and checked by enforcer/dependency conventions already in the parent POM (keep the `reactor`-level module wiring explicit).

### 1.2 New module: `manipulation-registry`

Unfrozen library, published with the project version, **not a plugin**, not part of the SPI-covered modules. One purpose: *the schema model a registry serves, below any framing family and above any format*.

Contents (moved or new, package `io.github.tombentley.kroxylicious.manipulation.registry`):

| Type | Kind | Notes |
|---|---|---|
| `SchemaId` | interface (open) | one registry-id namespace. `String describe()` for messages; implementations are immutable value types (records) with value equality. See §1.6. |
| `SchemaCompiler` | interface | SL-discoverable. `String rawSchemaType()` (case-insensitive match), `Object compile(SchemaId key, String schemaText)`; key used for failure attribution only. See §3. |
| `SchemaEntry` | final class | open container: `SchemaId schemaId()` (same accessor name as `Frame` and `SchemaResolvingException` — one concept, one name), `String rawSchemaType()` (verbatim), `@Nullable compiledAs(Class<T>)`, `isCompiled()`, `unsupported`/`compiled` factories. `int schemaId()` → `SchemaId schemaId()`; nothing else changes shape. |
| `SchemaConformance` | interface | **NEW** — format-agnostic conformance predicate, bounded result. See §1.7/§4. |
| `ConformanceOptions` | record | **NEW** — the single options channel for a conformance check: common knobs as typed components (today `maxProblems`), format-specific bounds as namespaced `long` keys (`formatLimits`). See §1.7. |
| `ValidationProblem` | record | `ValidationProblem(String code, String locator, String message)` — one conformance failure. See §1.7/§4. |
| `SchemaCompilers` | class | SL resolver + explicit registration; duplicate raw type ⇒ startup failure. See §3. |
| exceptions | moved | `registry.exception` sub-package: `RegistryContentException`, `RegistryUnavailableException`, `SchemaResolvingException` (now carries `SchemaId`), `SchemaNotFoundException` (landed with PR #15, carries `int schemaId` — moves to `SchemaId` in the same pass, settled); plus **new** `SchemaConformanceException extends RegistryContentException` carrying `List<ValidationProblem>` (§1.7) |

Explicitly **not** in `manipulation-registry`: wire framing, HTTP, caches, codecs, validation rule bodies, any Jackson/Avro/networknt reference. No `validate` package.

### 1.3 `manipulation-framing-confluent`, slimmed

Keeps: `ConfluentFraming` (wire-only; `Frame` keeps `int schemaId` — wire fidelity is non-negotiable), the Confluent registry client/cache (landed with PR #15), the Confluent `ContentId(int)` record. Drops: `org.apache.avro` and `com.networknt:json-schema-validator` outright — both are used only by the compilers and validation helpers. Keeps `jackson-databind` `provided` (the client parses registry responses with it — confirmed at #15 merge time; keep it precisely scoped, same as today). The networknt dependency's exclusion (`me.fabriciorby:maven-surefire-junit5-tree-reporter`) travels with it to `manipulation-format-json-jackson2`. Gains: `SchemaCompilers` eager-load hook at client startup (duplicates fail the filter at startup, never at record time).

### 1.4 `manipulation-format-json-jackson2`, extended

Gains: `JsonSchemaCompiler` (moved; SL registrant via `META-INF/services`), `JsonSchemaConformance` (the artifact — wraps the networknt `JsonSchema`, see §4), and the JSON half of the current `SchemaValidation` as the artifact's `problems()`: strict `FAIL_ON_TRAILING_TOKENS` + `FAIL_ON_READING_DUP_TREE_KEY` + `USE_BIG_DECIMAL_FOR_FLOATS` readTree, strict UTF-8 with a single tolerated leading BOM, 2020-12 dialect default via `SpecVersionDetector.detectOptionalVersion(node, true)`, `DisallowSchemaLoader` — all three mapper strictness flags exactly as built today. New code in the module root package (codec-like shared helpers live in the root; transformations stay in their own packages — N1/G5). Keeps everything it already ships. Bootstrapping order note: this rename and its packages came in PR #15 (`7571916`); do **not** redo or fork it.

### 1.5 `manipulation-format-avro-generic`, new

Per the F recipe in `2026-12-spi-redesign.md`, flavoured per N1, with the schema tooling shared by all future Avro flavours:

- `AvroSchemaCompiler` (moved) — SL registrant; `Schema.Parser` per call (Avro parsers are not thread-safe); artifact is `AvroSchemaConformance` (below), which also carries the raw `Schema` for the codecs.
- `AvroSchemaConformance` — the allocation-free `BinaryDecoder` walk as built in #15 (`f9254b1`; never materialises a datum graph, so attacker-declared repetition counts cannot drive allocation), **trailing-garbage rule lives here**, problems returned as data; the declared-element bound and `MAX_AVRO_DEPTH` (1024) move with it. Locator: `/` in v1 (see §4.4). The enforcer's per-plugin `avroMaxDecodedItems` travels as `formatLimits["avro.maxDeclaredItems"]` (default 1,000,000 when unconfigured; `0` disables).
- `RegistryAvroCodec` — public, framing-agnostic base holding all parse logic; tag `tag()` final on the base, `(getClass(), schemaKey)`.
- `RawAvroCodec` — Avro binary with out-of-band schema (configured schema text), no framing; tag `(RawAvroCodec.class, <fingerprint of parsed schema>)` — fingerprint is a hash of the schema's canonical text; document the exact canonicalisation chosen at implementation time and pin it with a test.
- `ConfluentAvroCodec` — the (Confluent framing × Avro encoding) shell; constructor-only, no logic; tag `(ConfluentAvroCodec.class, ContentId)`. Schema-scoped instances via `forSchemaId`-style factory cached beside the entry (id-schema-scoped codec instances cached next to `SchemaEntry`); cold id ⇒ `SchemaResolvingException`; `write` re-frames byte-exactly; `PayloadCodecConformanceTest` green; golden-wire round-trip tests.
- `META-INF/services/io.github.tombentley.kroxylicious.manipulation.registry.SchemaCompiler` → `…format.avro.generic.AvroSchemaCompiler`. Apicurio ccompat: configuration, never classes (unchanged). Glue shell: deferred — decide when `manipulation-framing-glue` is committed (shell module vs optional-dep shell; see §4.6).

Dependencies: `manipulation-registry`, `manipulation-framing-confluent` (shell only), `manipulation-spi` (+ test-jar for the conformance kit), `org.apache.avro`. Package root: `io.github.tombentley.kroxylicious.manipulation.format.avro.generic`.

### 1.6 The shared `SchemaId` design

The id type is coupled to the registry API — unavoidably — so make the coupling explicit and total:

```java
// manipulation-registry
public interface SchemaId {
    /** Stable, printable description of the id's namespace and value — for logs and messages. */
    String describe();
    // Contract: implementations are immutable value types (records) with value equality;
    // equality must hold across JVMs (no identity-based keys).
}
```

Family modules provide the records (examples; final shapes settled at implementation):

| Family | Record | Width on wire |
|---|---|---|
| Confluent (and ccompat default / native v3 default) | `ContentId(int value)` | 4 bytes |
| Apicurio ccompat, `globalId` mode | `GlobalId32(int value)` | 4 bytes |
| Apicurio v2 legacy (only if `-framing-apicurio-v2` is ever committed — currently G6-rejected) | `GlobalId64(long value)` | 8 bytes |
| AWS Glue | `GlueSchemaVersionId(UUID value)` | 16 bytes |

Decisions baked in:

- **Equality semantics are the interface contract** (like `CodecTag`'s schemaKey rule). Tag keys become `SchemaId` records — value equality across JVMs, no boxing-widening, no `Long.valueOf` ritual.
- **Wire stays wire.** `ConfluentFraming.Frame` keeps `int schemaId`; id records are minted at the registry-fetch seam (cold path) and at codec construction (startup), never per record. Family caches keep keying on the wire primitive internally; `SchemaEntry` carries the typed id because entries are fetched once and cached forever.
- **Namespacing is the point.** `ContentId(123)` ≠ `GlobalId32(123)` by type — a Confluent id and an Apicurio-ccompat-globalId-mode id can never confuse each other inside one JVM, even though both are 32-bit ints on the wire. This is the property that makes mixed-registry deployments representable.
- **Config-time framing⇄registry check, enabled later.** Registry clients declare `understoodSchemaIdTypes() : Set<Class<? extends SchemaId>>`; framings expose `schemaIdType()`; filter startup validates the pair and fails naming both (e.g. ccompat configured with the wrong endpoint). File as its own follow-up issue; do not build it here. The `SchemaId` design makes it possible without a closed type set.
- **Rejected alternatives (recorded):** (a) `String` keys — erases exactly the namespace information that matters; parses-and-prays at record time. (b) Generics (`SchemaEntry<K>`) — the pairing is operator config, never static wiring, so `K` only ever enforces at a boundary where nobody statically knows the parameter; `K extends SchemaId` is ceremony over the interface (discrimination lives in the records), `K = Integer` collapses `ContentId32`/`GlobalId32` back to one type; catch-clauses (`SchemaResolvingException<K>`) are erasure-hostile; ServiceLoader goes raw. (c) `long` — still cannot hold a Glue UUID; half-measure.

### 1.7 The conformance contract — one predicate, problems as data

The user-facing operation is *"ensure it's schema-valid"* — a single predicate the operator never thinks about per format. The compiled artifact is therefore also the conformance checker; nothing else is needed at the call site:

```java
// manipulation-registry
public record ValidationProblem(String code, String locator, String message) { }

public interface SchemaConformance {
    /** Default for {@link ConformanceOptions#maxProblems()}, and the absolute ceiling on it. */
    int MAX_PROBLEMS = 10;

    /** Conformance problems with the payload; empty when it conforms. Never throws for a
     *  non-conformant payload — non-conformance is data, not an exception. Returns at most
     *  {@code options.maxProblems()} problems; a full list means there may be more (truncation is
     *  not signalled in-band). */
    List<ValidationProblem> problems(ByteBuffer payload, ConformanceOptions options);
}

public record ConformanceOptions(int maxProblems, Map<String, Long> formatLimits) {
    /** Every default: the standard cap on reported problems and no format-specific bounds. */
    public static final ConformanceOptions DEFAULT = new ConformanceOptions(SchemaConformance.MAX_PROBLEMS, Map.of());
}
```

No overloads, no format dispatch at the call site: one signature, chosen because there are no existing callers to keep compatible. **The options channel is one lane, two kinds of traffic:**

- **Common knobs — typed record components.** Today: `maxProblems`, clamped to `1..MAX_PROBLEMS` at construction (the ceiling is absolute — an operator may only ask for *fewer* problems than the default, never more). Future common knobs are added as further record components (pre-freeze: free; post-freeze: MINOR, additive). In particular `MAX_PROBLEMS` stays the default and the hard bound, so the per-record memory guarantee never depends on the caller.
- **Format-specific bounds — `formatLimits`, namespaced `long` keys.** Bounds on "how big the thing may be" are inherently library/format-specific (Avro's declared array/map elements ≠ Jackson's tree size ≠ anything networknt offers), so they travel as `formatLimits` with per-format namespaced keys, e.g. `"avro.maxDeclaredItems"` (default 1,000,000, `0` disables — the `avroMaxDecodedItems` bound). Keys are `String` → `Long` because limits are sizes and counts. `formatLimits` is defensive-copied and unmodifiable; unrecognised keys are **ignored by design** (the caller cannot know the artifact's format, so loud rejection would false-positive on every cross-format deployment); a recognised key whose value is out of range is a permanent failure naming the key (fail-closed where decidable).

- **Bounded results are part of the contract.** At most `options.maxProblems()` problems are returned (never more than `MAX_PROBLEMS` (10)): it bounds the memory a conformance check can pin on a record, and it avoids painful drip-feeding — a payload with hundreds of violations yields one ordered, complete-enough list rather than one problem per retry. Truncation happens after deterministic ordering, so the cap is stable across calls. `maxProblems` defaults to `MAX_PROBLEMS`; lowering it per call is supported by the contract, but no Proxy User-facing knob is exposed yet (that may arrive as MINOR later if a real operator demands it).
- **`code`** — machine-ish token for attribution and logging, e.g. networknt's `ValidationMessage.getCode()` (`required`, `type`, …); Avro v1 uses `decode` / `trailing-garbage`. Empty string when a format has no natural code — never null. **Not coupled to metrics**: cardinality is undefined today and unenforceable in general, so nothing (release notes, plugin metrics) may present it as a metric label until that changes; it exists for logs and human/operator diagnosis.
- **`locator`** — format-specific path into the payload, documented per format:
  - JSON Schema: **RFC 6901 JSON Pointer** (e.g. `/order/items/0/sku`), derived from networknt's `instanceLocation` (`JsonNodePath`; verify RFC 6901 escaping of `~`/`/` and pin with tests).
  - Avro v1: `/` (root) — the per-call decode-discard walk does not track a path (§4.4).
  - Locator is **opaque to the engine**: present for humans and logs; nothing branches on it. Documented as a convention, not an SPI contract.
- **`message`** — human-readable detail; no format guarantees beyond non-null.
- **Never throws** for non-conformance. Throws only for unusable artifacts — and with every artifact a `SchemaConformance`, the old wrong-kind `IllegalArgumentException` path and the `supported: AVRO, JSON` hardcoded message disappear entirely; unknown raw type is still a permanent failure naming the raw type (via compiler resolution), unchanged.
- **Deterministic order, capped.** Implementations sort problems by `(locator, code)` and truncate to `options.maxProblems()` before returning; truncation is not signalled in-band (a full list may mean more exist). Callers that want "is there anything wrong" are unaffected; callers that log see a stable, bounded prefix.
- **Engine boundary stays exceptions — but the data survives.** The enforcer maps `problems()` non-empty ⇒ permanent failure **carrying the `List<ValidationProblem>`**: a `SchemaConformanceException extends RegistryContentException` in `manipulation-registry`, holding the (capped) list and a joined human-readable message. The list is available both at the call site (log each problem) and at the catch site — no drip-feeding, no detail loss, no metrics coupling.
- **Detail is discarded on success.** On the conforming path the problems list is empty by construction (Avro: the decode itself is the check; JSON: validation returns the full set, discarded or filtered). Networknt's `OutputFormat`/`ExecutionConfig` (`FAIL_FAST`, `debug`, annotation collection) and the 2020-12 output shapes are deliberately **not** surfaced; a knob would be speculative today and can be added as MINOR to an unfrozen module later if a real operator asks.

### 1.8 `SchemaValidation` is deleted — not moved, not faded

The Avro half becomes `AvroSchemaConformance.problems()`; the JSON half becomes `JsonSchemaConformance.problems()`. The joint façade (`validateAvro`/`validateJson`/`requireAvroConforms`/`requireJsonConforms`) has no home that isn't either a cycle or a leak, and no consumer that should exist after this plan. The enforcer (landed with PR #15) moves to `entry.compiledAs(SchemaConformance.class).problems(payload, options)`, where `options` is built at configure time and carries `avroMaxDecodedItems` as `formatLimits["avro.maxDeclaredItems"]` when configured (defaults apply otherwise). The recast issue (#16) then gets a codecs-and-conformance world for free.

---

## 2. Moves (relocations), faithfully, one commit each or in coherent small steps

| From (`manipulation-framing-confluent`) | To | Kind |
|---|---|---|
| `registry/SchemaCompiler.java` | `manipulation-registry` | signature: `int schemaId` → `SchemaId key`; SL-add via `SchemaCompilers` |
| `registry/SchemaEntry.java` | `manipulation-registry` | `int schemaId()` → `SchemaId schemaId()`; javadoc re-anchored |
| `registry/AvroSchemaCompiler.java` | `manipulation-format-avro-generic` | artifact becomes `AvroSchemaConformance`; tests move with it |
| `registry/JsonSchemaCompiler.java` | `manipulation-format-json-jackson2` | artifact becomes `JsonSchemaConformance`; tests move with it |
| `registry/exception/*` | `manipulation-registry` (`.registry.exception`) | unchanged semantics; `SchemaResolvingException` and `SchemaNotFoundException` carry `SchemaId` |
| `validate/SchemaValidation.java` | **deleted**; halves become artifact `problems()` impls | enforcer call sites updated; wrong-kind/`IllegalArgumentException` path deleted with it; the walk + `ItemBudget` + `MAX_AVRO_DEPTH` move with the Avro half (incl. `SchemaValidation.DEFAULT_MAX_AVRO_ITEMS` → the Avro artifact's default `formatLimits["avro.maxDeclaredItems"]` = 1,000,000 — the enforcer stops referencing any Avro constant: unconfigured ⇒ `ConformanceOptions.DEFAULT`, artifact default applies); the bomb-test fixtures in `SchemaValidationTest` move with the Avro conformance tests |
| `framing/ConfluentFraming.java` | stays | `int schemaId` untouched (wire); `ContentId` minted at the client/fetch seam |
| `META-INF/services/…registry.SchemaCompiler` (main resources; lists the built-ins) | entries move | re-created in each format module naming its compiler; the framing module ships **no** SL file after the move |
| `META-INF/services/…registry.SchemaCompiler` (test resources; `BombCompiler`) | moves | follows the compiler-resolution tests into `manipulation-registry` |
| `registry/package-info.java`, `registry/exception/package-info.java`, `validate/package-info.java` | move with their packages | re-anchored — they name the compilers and helpers by FQCN |
| tests (`SchemaEntryTest` etc.) | alongside their subjects | compiler tests move with compilers; entry tests re-anchored on `SchemaId` fixtures (`TestSchemaIds`? or `ContentId` directly) |

---

## 3. Service discovery (`SchemaCompilers`) — the SL contract

- Format modules ship `META-INF/services/io.github.tombentley.kroxylicious.manipulation.registry.SchemaCompiler` containing their compiler FQCN (one line). Nothing else registers itself. (The framing module's existing SL file, listing the built-ins, goes away with the move — the entries re-appear in the format modules.)
- **As built today, built-in compilers are constructed first and any ServiceLoader registrant duplicating a built-in raw type is *silently dropped* (first match wins). This plan deliberately reverses that:** at **filter/client startup** the family client calls `SchemaCompilers.load()` (ServiceLoader over **TCCL**, explicit fallback to the module classloader), builds an immutable case-insensitive map `rawSchemaType → SchemaCompiler`. **Duplicate raw type across jars ⇒ configure-time failure naming both classes** — mirroring Kroxylicious' duplicate-plugin-name rule; never a record-time decision.
- Explicit registration API (`SchemaCompilers.register(...)`) exists for tests and embedded use, and for deterministic ordering in ITs; a raw type claimed both by SL discovery and explicit registration fails at startup like any other duplicate. Deterministic and loud beats convenient and silent.
- No compiler for a raw type ⇒ `SchemaEntry.unsupported(...)` as today ⇒ every consumer fails permanent naming the raw type. Byte-identical to today's unknown-type behaviour; no special cases in the enforcer.
- Shading rule extended: "never shade SPI-visible modules" now covers `META-INF/services/…SchemaCompiler` entries — add to the codec-authoring issue (#24) as a documented failure mode with a lint/compile-time suggestion.
- Thread-safety: loaded map is immutable; compilers are thread-safe (existing contract unchanged).
- One raw type per compiler class, ever. `-avro-specific` (if it ever exists) depends on `manipulation-format-avro-generic` for the compiler — never registers its own. Same for `-json-jackson3` vs `-json-jackson2`; if that day comes, extract `-format-<format>-schema` then.

---

## 4. Notes and sharp edges

### 4.1 Artifact = compiler product = conformance checker
`AvroSchemaCompiler.compile` returns `AvroSchemaConformance` (wrapping the parsed `Schema`); `JsonSchemaCompiler.compile` returns `JsonSchemaConformance` (wrapping networknt's compiled `JsonSchema`). Codecs read the same object (`compiledAs(AvroSchemaConformance.class)`), conformance callers read it via the shared interface (`compiledAs(SchemaConformance.class)`) — one object, two typed views, zero duplication of the schema graph.

### 4.2 Failure mapping at the seam (unchanged semantics)
Family client maps transport → `RegistryUnavailableException` (temporary). Compiler maps content → `RegistryContentException` (permanent). Conformance callers get problems as data. Engine maps to record failure. Nothing about categorisation changes; it now generalises across Glue/Apicurio by construction.

### 4.3 networknt mapping, concrete
`validate(JsonNode) : Set<ValidationMessage>` ⇒ stream to `ValidationProblem`: `code = m.getCode()`, `locator = rfc6901(m.getInstanceLocation())` (`JsonNodePath` — confirmed present in networknt 1.5.9 alongside `getCode()`/`getMessage()`; verify `JsonNodePath.toString()` shape or render manually with `~0`/`~1` escaping; pin with tests), `message = m.getMessage()`. Fail-fast and annotation-collection knobs stay off. `Set` iteration order is unspecified — sort problems by `(locator, code)` and truncate to `options.maxProblems()` before returning so logs and messages are deterministic.

### 4.4 Avro conformance, concrete
Per call: the allocation-free `BinaryDecoder` walk as built in #15 (`f9254b1`) — walk the parsed `Schema` with a `BinaryDecoder`, materialising nothing (a hostile payload declaring ~10⁹ zero-byte array elements costs bytes-on-wire, not heap), bounded by an **item budget** on total array/map elements (default 1,000,000; the enforcer's `avroMaxDecodedItems` travels as `formatLimits["avro.maxDeclaredItems"]`; `0` disables) and `MAX_AVRO_DEPTH` (1024) nesting. On `IOException | RuntimeException` (budget and depth breaches included) ⇒ one `ValidationProblem("decode", "/", rootMessage(e))` — the message carries the bound detail, as today; else `remainingBytes() > 0` ⇒ `ValidationProblem("trailing-garbage", "/", n + " trailing byte(s) after the value")`; else empty list. Avro therefore yields at most ~1 problem per call — comfortably under the cap. The bomb-test fixtures (`SchemaValidationTest`'s `avroMaxDecodedItems` cases) move with the artifact. Locator stays `/` until someone needs a real path; a path-tracking reader (custom `Decoder`/field hooks) is a known future upgrade.

### 4.5 `RawAvroCodec` schema fingerprint
CodecTag javadoc blesses SDK-canonical fingerprints (e.g. Avro structural hash). Avro library support for an official canonical form is spotty; decide between (a) hash of `Schema.toString()` (schema-text-normalised, documented), (b) an explicit canonicaliser. Either way: pin the choice with a test vector and document it in the codec's javadoc — tag stability across JVMs is load-bearing for the reuse check.

### 4.6 Glue codec shell, deferred
`ConfluentAvroCodec` can live in `-format-avro-generic` with a `framing-confluent` dependency (format → framing direction, fine). A Glue shell in the same module would drag Glue deps onto Confluent deployments — not acceptable; options at Glue-commit time: (i) shell ships in the Glue module (framing → format — currently forbidden), (ii) optional/provided dep + class-presence gating, (iii) extract a `-framing-<family>-avro` shell module. No decision before a Glue commitment; documented here so nobody is surprised by the dependency arrow direction at review time.

### 4.7 Prose changes
`manipulation-framing-confluent/README.md` rewritten to the slimmed scope; new module READMEs; parent POM `modules`, `dependencyManagement`, properties (`avro`/`json-schema-validator` migrate to the format modules), README table, the module-list references under `docs/` (`_modules/proc-installing.adoc`, `_modules/proc-codec-using-plugin.adoc`, `plugin-developer-guide.adoc`), `docs/spi-compatibility.adoc` (new/changed packages called out as unfrozen), root `README.md` module list, module-list grep over docs.

---

## 5. Sequencing

Prerequisite: **PR #15 merged to `main`** and the in-VM ITs green — landed 2026-12-16 (`cad74c5`). Then, in order (each step green):

1. `feat(registry): introduce manipulation-registry` — module, `SchemaId` (+ `ContentId` contributed by framing-confluent), `SchemaEntry`, exceptions, `SchemaConformance`, `ConformanceOptions`, `ValidationProblem`, `SchemaConformanceException`, `SchemaCompilers` (SL + explicit registration), tests.
2. `refactor(framing-confluent)!: move registry model to manipulation-registry` — relocations; wire int preserved at the seam; SL eager load at startup; drop avro/networknt deps; README/docs updated. (**!** because `SchemaEntry`'s key type changes — unfrozen-module break, fine pre-0.1.0, must appear in #12 notes.)
3. `feat(format-json-jackson2): JSON schema compiler + conformance artifact` — move `JsonSchemaCompiler`, add `JsonSchemaConformance`, SL file; `SchemaValidation`'s JSON half deleted with the envelope.
4. `feat(format-avro-generic): new module with codec` — compiler, conformance artifact, `RawAvroCodec`, `RegistryAvroCodec`, `ConfluentAvroCodec`, conformance kit, golden-wire tests.
5. `refactor: delete SchemaValidation; enforcer to compiledAs(SchemaConformance.class)` — enforcer call-site change (lives in PR #15's merged tree): `problems(payload, options)`, `options` built at configure time from `avroMaxDecodedItems`; `IllegalArgumentException` path deleted.
6. `chore(docs): module lists, compatibility notes, #12 release-notes addenda` (see §6).
7. File follow-up issues: framing⇄registry config-time check; Avro path-tracking locator (optional); metrics codes (feeds #21).

Ordering rationale: 1→2 before 3/4 so format modules are born against the final home of the model; 3 and 4 are independent; 5 requires both; 6/7 are aftermath.

A note on process: under `dev/README.md` this plan is added in its own PR and then executes one task per PR; the file naming follows `YYYY-MM-feature-name.md`.

---

## 6. Release-notes (#12) addenda this plan produces

- New unfrozen module `manipulation-registry`; new unfrozen module `manipulation-format-avro-generic`.
- **Breaking (unfrozen, pre-0.1.0):** `SchemaEntry`/`SchemaResolvingException`/`SchemaCompiler` now carry `SchemaId` (typed id namespaces; Confluent `ContentId`); `int schemaId()` call sites re-compile.
- Format discovery is SL-driven: co-installed `manipulation-format-json-jackson2` / `manipulation-format-avro-generic` register their compilers; unknown raw type behaviour unchanged (permanent failure naming the type).
- `manipulation-framing-confluent` no longer transitively provides `org.apache.avro` or `json-schema-validator` — co-install the format modules you need.
- Proxy User-facing enforcer config is unchanged: `avroMaxDecodedItems` (default 1,000,000; `0` disables) now travels as `formatLimits["avro.maxDeclaredItems"]` on the shared `problems(payload, options)` call — same semantics, same default, no configuration change.
- `SchemaValidation` (framing module) removed; conformance is `compiledAs(SchemaConformance.class).problems(payload, options)` — non-conformance is data (`ValidationProblem`), capped at 10 problems per call by contract, not an exception. The enforcer fails the record with `SchemaConformanceException` (permanent) carrying the capped list.
- `ValidationProblem.code` is for human/operator attribution, **not** a metrics label (cardinality undefined/unenforceable at 0.1.0).
- `#16` recast unblocked against codecs that exist.

---

## 7. Explicitly not doing

- No `manipulation-framing-glue`, `manipulation-framing-apicurio-v2` — they remain uncommitted families (G6: v2 framing only on real demand; Glue only if committed). This plan builds the layer that makes them *cheap*, nothing more.
- No config-time compatibility enforcement in the filter (filed as follow-up; §1.6).
- No `manipulation-format-avro-specific`, no `-json-jackson3`, no `-format-<format>-schema`.
- No verbosity/detail knobs on `SchemaConformance` (§1.7).
- No edits under any `spi.*` package — the plan adds unfrozen modules only. (Class *renames* are not forbidden as a matter of policy, pre-0.1.0 or post, but an SPI-visible rename is its own explicit decision with #12 cost; this plan contains none, and no rename is needed for consistency.)
- No change to the **wire contract** of the Confluent-family framing: envelope bytes, `int schemaId` on `ConfluentFraming.Frame`, and the zero-copy slice view sharing memory with the source buffer. Names of unfrozen-module classes are not sacred — this plan already renames accessors to one concept-one-name (`schemaId()` everywhere). Any further rename for consistency is fair game; say the word.
- No change to Apicurio = configuration-only support.

---

## 8. Decisions from review (2026-12-16)

1. **`ValidationProblem.code` — keep it, decoupled from metrics.** Cardinality is undefined today and unenforceable in general; nothing may present it as a metric label at 0.1.0. It stays for logs and operator attribution (JSON: networknt's `getCode()`; Avro: `decode` / `trailing-garbage`; empty string when absent). Revisit only with a concrete, bounded code vocabulary.
2. **Naming — `ValidationProblem`.** Settled.
3. **Avro locator — `/` for now.** A real path-tracking reader is eventually needed, but is out of scope for this work; noted as a future upgrade, not a blocker.
4. **Bounded conformance results — in the contract.** `SchemaConformance.MAX_PROBLEMS = 10`; implementations truncate after deterministic `(locator, code)` ordering; the limit is deliberately **not** configurable yet (hard cap bounds per-record memory and avoids drip-feeding multiple problems across retries). Truncation is not signalled in-band; a full list may mean more exist.
5. **Enforcer boundary — pass the list.** The record failure carries the `List<ValidationProblem>` (`SchemaConformanceException extends RegistryContentException` in `manipulation-registry`); no joined-string-only flavour.

6. **Test fixture for `SchemaId` equality — settled.** Pick at implementation time between reusing `ContentId` records directly and a `TestIds` helper in the registry test-jar; no constraint either way.
7. **`SchemaNotFoundException` — settled.** It landed with PR #15 (in `manipulation-framing-confluent`, carrying `int schemaId`); it moves in step 2, in the same pass as the rest of the exceptions. (The condition this entry recorded is resolved.)
8. **Conformance options — one lane, two kinds of traffic.** (Review, 2026-12-16, second pass.) Same interface for every format, no overloads, and no existing callers to keep compatible. `4`'s concern stands and is refined: `ConformanceOptions(int maxProblems, Map<String, Long> formatLimits)` is the single options channel — common knobs as typed components (`maxProblems`, clamped to `1..MAX_PROBLEMS`; the ceiling is absolute), format/library-specific bounds as namespaced `long` keys in `formatLimits` (Avro: `avro.maxDeclaredItems`; values are longs because bounds are sizes and counts). Unrecognised keys are ignored by design (the caller cannot know the artifact's format, so loud rejection would false-positive across formats); a recognised key with an out-of-range value is a permanent failure naming the key. This refines `4`: the cap is still absolute and still has no Proxy User knob; the contract simply carries the (clamped) value instead of hard-coding it at the call.
9. **Avro conformance is the #15 walk, not a reader.** (Same pass.) The intermediate sketch of `AvroSchemaConformance` as a per-call `GenericDatumReader` contradicted the as-built `f9254b1` design (allocation-free `BinaryDecoder` walk + declared-element `ItemBudget` + `MAX_AVRO_DEPTH` — the allocation-bomb control the enforcer's `avroMaxDecodedItems` configures). Corrected in §1.5/§2/§4.4: the walk moves with its tests; the knob survives as `formatLimits["avro.maxDeclaredItems"]`.

§8 is now fully settled: nothing in this plan awaits a decision before execution.
