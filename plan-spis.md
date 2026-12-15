# Plan — SPI redesign: module merge, exception propagation, CodecTag identity, record context, composition

**Status:** proposed; nothing implemented. This document supersedes `plan.md`'s Phases 1–2 and its §1.1 scope-discipline rows (it absorbs and re-sequences them — see traceability). `review1.md`/`review2.md`/`plan-manipulation.md` stay as written. Complements: `plan-validation.md` (the revised PR #13 work built on top of this) and `plan-post.md` (post-merge mop-up).

**Governing constraint:** 0.1.0 (issue #12) has not been cut. The freeze in `docs/spi-compatibility.adoc` covers `manipulation-records`, `manipulation-spi`, `manipulation-payload-spi` from first release onward, enforced by the (currently inert) japicmp gate. Today is the only window in which any of the following is legal without a MAJOR.

**Observed state of `main` (verified 2026-12-14):** `b9310df` — none of plan.md's Phase 1 commits have landed (no `refactor(...)!:` commits; only docs/CI since `cd44420`). The PR branch `schema-registry-enforcer` sits at `6f5edd5` on base `f1c260e`, in both `/tmp/pr13` and `/tmp/shared/kroxy-pr13` (detached). Everything here therefore lands on `main` **before** the rebase in `plan-validation.md`.

**Execution order (deliberate):** S1 (module merge) → S2 (sealed hierarchy + the two plan.md renames, adapted) → S3 (Class-based `CodecTag`) → S4 (exception propagation through `ApplyTo`/chain) → S5 (record context; skippable, see gate G1) → S6 (composite/chain payload plugin) → S7 (framing library module foundation). Each phase is a small number of green-per-commit steps on `main`; after all of them, `plan-validation.md` executes.

**Commit style:** Conventional Commits with a scope — `<type>(<scope>)[!]: summary`. The scope is the module area (`spi`, `filter`, `sdk`, `plugins`, `records`, `format-confluent`, `schema-registry`, …); cross-cutting commits name the areas comma-separated (`sdk,filter`); pre-freeze changes to the SPI contract carry `!`.

**Scope discipline:** everything below is SPI-or-below. No change to the record edit model, the fold's fold semantics, or the record-scope contract's shape (except: additive `StageInput` accessors in S5, if landed). The higher-level memo (#14) is **out of scope**; this plan deliberately makes it cheaper to decide later, not obsolete.

---

## 1. Decisions

### 1.1 Decisions taken (binding) — SPI redesign session

| # | Decision |
|---|----------|
| **M1** | **Single SPI module.** `manipulation-payload-spi` is merged into `manipulation-spi` (packages `io.github.tombentley.kroxylicious.manipulation.spi` and `…payload` unchanged — no type moves at this step). `kroxylicious-api` is **`provided`-scoped** on the merged module (compile-visible to plugins, non-transitive for consumers; the engine supplies it). `manipulation-records` stays separate (frozen, `kroxylicious-api` stays a normal dep — its public API uses kroxylicious `Header`/`RecordHeader`). `manipulation-sdk` stays as-is (unfrozen home of `RecordMemberTarget`). Rationale: one freeze unit, one japicmp target, exception hierarchy has one natural home, layering expresses *packages*, not artifacts. Consumers who embed the low-level SPI get nothing transitive beyond what they already had. |
| **S-B** | **Exception propagation through `ApplyTo` (and the composite/chain).** The payload-scope contract is reworded from "Exception types and wrapping are unspecified" to a **specified categorisation channel**: throwing `PermanentTransformException` / `TemporaryTransformException` (or any subclass) inside a payload step signals permanent vs temporary failure; the calling machinery **preserves the categorisation** (wrapping with plugin + member attribution for context) instead of flattening everything to permanent. Any other exception type ⇒ permanent, exactly as `RecordFold.failureFor` treats record-scope steps. This removes the load-bearing permanent-wrap and unblocks recasting `SchemaRegistryEnforce` as a payload plugin, which in turn is the only memo-population path without new record-scope API. Symmetric with the sealed `StepOutcome` precedent; additive semantic strengthening on a pre-freeze surface. |
| **T1** | **`CodecTag` becomes class-typed.** `record CodecTag(Class<? extends PayloadCodec<?>> codec, @Nullable Object schemaKey)`. `codecId` (String) is **deleted**. Consequences: (a) identity is globally unique by class + package — third parties get namespacing from the compiler, not from a string convention; (b) Confluent framing stops being smuggled inside `codecId` ("confluent-avro" was two dimensions flattened into one); (c) schema-scoped codec instances (per-schema-id tag) are the *intended* pattern for registry codecs — `(ConfluentAvroCodec.class, 123L)` is exactly the right tag; (d) `treeType()` remains **mandatory** for reuse checks (Avro/Protobuf have no common supertype; Jackson 2 vs 3 split) — do not fold it into the tag; (e) reuse check compares classes with `==`. **Migration:** `JsonCodec` → `(JsonCodec.class, null)`; package-info / tag javadoc rewritten; conformance test unchanged in spirit; shading rule documented (see risks). |
| **X1** | **Record context on the payload scope** — read-only, current-folded, out-of-band-nullable: `topic()`, `subject()`, `headers()` as **new default methods on `PayloadContext`** (MINOR-additive when added post-freeze, free now), returning plain `@Nullable` types (own `HeaderView` record — the payload contract stays free of kroxylicious-api types). Semantics: headers are the **folded** headers *as of this step* (same question and answer as `resolved()` at record scope); `subject` is direction-dependent (producer principal INTO_CLUSTER, consumer principal OUT_OF_CLUSTER); null/empty out-of-band (tests, `simple()`). Requires additive `StageInput.topic()`/`subject()` (record-scope SPI, pre-freeze) plus plumbing from the work-item (`topicName`, authenticated principal — already available where the fold is built). **Gate G1:** land only if issue D (header-carried schema id) is taken in this cycle or subject-capture is committed for 0.1.0/0.2.0; otherwise defer wholesale. Default methods keep the zero-cost deferral. |
| **C1** | **Composition via a composite `Chain` payload plugin** (in `manipulation-plugins`, unfrozen), configured `steps: [ { plugin, config } ]` with the same strict, `@PluginImplName(PayloadTransformService.class)` binding style as `ApplyTo.via`. **Rejected:** extending `ApplyTo`'s `via` to a list (reopens settled H2-adjacent config grammar for one value; the composite is additive and separately testable). **Semantics:** links run in configured order sequentially per member; first failure aborts the chain (partial tree edits discarded; the member fails); failures are case-preserved wrappers per S-B with attribution `chain step k (pluginName)`; null returns / exceptional children become permanent with chain-step attribution; configure-time cycle detection via a configure-depth guard (a chain resolving itself / mutual cycles ⇒ `PluginConfigurationException`), depth cap 8 as backstop; children resolve and configure at startup only — no record-time plugin resolution. **This is the mechanism that actually delivers "existing low-level memoisation" across plugins** (the tree threads through one payload lifecycle); it requires **codec alignment** for real reuse (a link reading with plain `JsonCodec` deopts silently to re-encode+parse — correct, slow). Framing codecs from S7 provide the aligned reads (schemaKey = registry id). |
| **F1** | **Framing is a library, not SPI.** New unfrozen module **`manipulation-format-confluent`**: `ConfluentFraming` (wire containment: magic byte + BE int32 id; `read`/`write`/`require`; `Frame` record `(int schemaId, ByteBuffer payload)` — slice, shares memory; `write` must reproduce the envelope byte-exactly; golden-wire round-trip tests), the registry client/compiled `SchemaEntry` (moved from PR #13 in `plan-validation.md`), and `PayloadCodec` implementations. **Not frozen**, deliberately: framing churns (new framings — header-id when X1 lands, Glue envelope; retry tuning; poison cache). Apicurio ccompat = same classes, client config only (identical wire bytes) — must never become a separate codec class. |
| **F2** | **Schema-scoped codec instances.** Tag is fixed at construction, schema id exists only at read time — so per-schema-id instances (`ConfluentCodecs.forSchemaId(id, registry)`), cached alongside `SchemaEntry` (ids immutable). This is what makes registry-id `schemaKey` tags possible at all; zero-marshalling across links keyed on `(CodecClass, id)`. |
| **F3** | **Prime-and-retry stays a plugin idiom; codecs never block.** Codec `read` on a cold id throws `SchemaResolvingException` (`TemporaryTransformException` subclass, in the framing module); the enclosing plugin/chain does the async fetch (executor + coalescing), primes, retries once. No async SPI anywhere; no engine pre-resolution (that would be the high-level machinery we're refusing to build). |
| **F4** | **Validation helpers live in the framing module, shared.** JSON: parse with `FAIL_ON_TRAILING_TOKENS`, `SpecVersionDetector … .orElse(V202012)` dialect default (R1), remote `$ref` disallowed by default (D2). Avro: `GenericDatumReader` per-call (D6 — not thread-safe to share), trailing-garbage assertion (R2). Content/transport exception split (2.2) as shared exception types (`RegistryContentException extends PermanentTransformException`, `RegistryUnavailableException extends TemporaryTransformException`, `SchemaResolvingException extends TemporaryTransformException`), reused by client, codecs and enforcer. One copy of each rule, used by every future framed plugin. |
| **Policy** | The project's documented 0.x-additive policy is **not** silently relaxed by this plan. The "should 0.x permit breaking minors" question is real but belongs to the #12 decision and needs a repo-wide doc/gate change if adopted; flagged here, decided there (see `plan-post.md`). |

### 1.2 Consciously accepted / inherited unchanged

- H1 (sealed `TransformException` hierarchy), `onAbsentMember` rename, H2 (member-target grammar) — **unchanged in content**, re-sequenced *after* the module merge (S2) so files are moved once. plan.md §2's three commits survive with paths adjusted; their content review is already done (reviews stay as written).
- D1 (poison cache), D2 (disallow remote refs), D3 (4xx permanent), D4/D6 (async coalesced fetch; no reader cache), durations, `recordMembers` — all stay with the plugin work → `plan-validation.md`.
- The flat member-target shape, `on: permanent|any`, warn-only mode absence — accepted as before (plan.md §1.3).

### 1.3 Explicitly out of scope

The #14 codec memo; recasting `SchemaRegistryEnforce` as a payload plugin (decided **against for this PR** — see `plan-validation.md` §1, rationale; revisited post-merge in `plan-post.md`); the record-scope topic-exposure issue for the enforcer (issue C); release mechanics (#12).

---

## 2. Phases (landing order; each phase green on its own)

### Phase S1 — `refactor(spi)!: merge manipulation-payload-spi into manipulation-spi`

- `manipulation-payload-spi` deleted; package `io.github.tombentley.kroxylicious.manipulation.payload` moves into `manipulation-spi` **unchanged**; test-jar (`PayloadCodecConformanceTest`) moves with it; consumers re-target (`manipulation-format-json`, `manipulation-sdk`, `manipulation-filter`, format/plugins modules).
- `manipulation-spi` dependencies: `manipulation-records` (normal), `kroxylicious-api` (**→ provided**), spotbugs-annotations. Payload code keeps its "no kroxylicious types in contract" property (enforced by review; an ArchUnit-ish check is optional).
- japicmp profile: covered modules drop `manipulation-payload-spi` (two modules: records, spi); `docs/spi-compatibility.adoc` rewritten to name **packages** as the covered contracts (`io.github.tombentley.kroxylicious.manipulation.spi`, `…payload`); `docs/upgrading-kroxylicious.adoc`, `operator-reference.adoc` module list, `packaging-info` javadoc updated; `plan-manipulation.md` module table touched for category mentions only.
- No behavioural change; `mvn -q verify`; ITs green.
- **Release notes:** `manipulation-payload-spi` removed; everything merged into `manipulation-spi`; `kroxylicious-api` now `provided` for the SPI modules; payload-scope contract unchanged in substance.
- One-way door: after 0.1.0 this is MAJOR. Decide now or never.

### Phase S2 — `main` rebased foundation: sealed hierarchy, `onAbsentMember`, member-target grammar

Exactly plan.md §2, adjusted for the merged module (paths under `manipulation-spi/.../spi/`), same three commits, same content, same docs sweep:

- **S2a** `refactor(spi)!: sealed TransformException hierarchy` (H1) — files now in merged `spi` package; new classes `PermanentTransformException`/`TemporaryTransformException` **next to `TransformException`** (payload code in S4 will import them from there); all call-site rewrites as plan.md Commit 1 (filter `RecordManipulationFilter`, `ProduceShortCircuit`, `RecordFold`, `OnError`, `ApplyTo` — the `TransforException.permanent` calls in `viaFailure` become `new PermanentTransformException(...)` here; S4 replaces them again); metric label `temporary`; docs incl. `operator-reference`, `plugin-author-guide` error-semantics rewrite, `spi-compatibility` new bullet.
- **S2b** `refactor(filter)!: rename ApplyTo config key absent → onAbsentMember` (unchanged scope).
- **S2c** `refactor(sdk,filter)!: unify member-target grammar` (H2; `manipulation-sdk` gains `RecordMemberTarget`; `ApplyTo.to` → `recordMember`; `headersWithKey(<name>)`).

### Phase S3 — `feat(spi)!: CodecTag — class-typed identity`

- `manipulation-spi/.../payload/CodecTag.java`: `public record CodecTag(Class<? extends PayloadCodec<?>> codec, @Nullable Object schemaKey)` — validation keeps `codecId`-equivalent invariants renamed (`codec` non-null; `schemaKey` unchecked identity contract documented), `toString` shows simple class name + schemaKey.
- `Payload.as(...)`/backing reuse check: `tag.codec() == target.codec()` exact-class test (replaces `codecId().equals(...)`); `schemaKey` comparison unchanged; `treeType()` check unchanged.
- `JsonCodec` (`manipulation-format-json`): tag `(JsonCodec.class, null)`; conformance kit (`PayloadCodecConformanceTest`) updated to the new tag shape; JSON plugins compile untouched.
- Docs: payload `package-info.java` "What a caller must know" — replace the `CodecTag`/`schemaKey` bullet with the new identity rule + **shading rule**: *codecs and SPI-visible modules must not be shaded/relocated/relocated-and-re-packaged; the `Class` object is the identity — a shaded duplicate deopts every tag check, never corrupts*; codec-authoring section in `plugin-author-guide.adoc` updated (tag recipe for third parties: `tag()` returns `new CodecTag(getClass(), schemaKey)` — per-schema scoping shown for registry codecs); `spi-compatibility.adoc` note (CodecTag frozen signature, `Class` attribute, sealed/frozen bullets unchanged).
- Release notes: `CodecTag` signature break (pre-freeze, noted for #12); `JsonCodec` tag change (invisible behaviourally — reuse still internally consistent).

### Phase S4 — `feat(filter): payload-scope failures propagate categorisation through ApplyTo`

- `ApplyTo.viaFailure` (`manipulation-filter`): case-preserving wrapper — recognized `PermanentTransformException`/`TemporaryTransformException` (any subclass) rethrown as the same case type with message `payload-scope plugin '<name>' failed for record member '<what>': <cause>` and the original as cause (attribute via message; fold attributes step index anyway). **Any other** exception ⇒ `new PermanentTransformException(..., cause)` (attribution wrapper) — unchanged default. The two `IllegalStateException` paths (null stage / null payload) stay permanent as-is. No new API types.
- `RecordFold.failureFor`: unchanged (already `instanceof TransformException ? as-is : permanent(...)`); unchanged behaviour for record scope.
- Docs: payload `package-info.java` "must not assume": the "Exception types and wrapping are unspecified" bullet becomes: **at run time a step signals permanent vs temporary by throwing `PermanentTransformException`/`TemporaryTransformException` (or subclass); the machinery preserves the categorisation; other exception types are permanent; the specific stack/attribution wrapping is still unspecified beyond the categorisation.** `plugin-author-guide.adoc` errors section gains the payload-scope paragraph + "subclass a case for structure, e.g. `RegistryUnavailableException`" cross-reference; `operator-reference.adoc` ApplyTo section: note nested temporary failures now yield `UNKNOWN_SERVER_ERROR` under `respond`, are **not absorbed** by `on: permanent`, and flip the `manipulation.errors{category}` label to `temporary`.
- Tests: `ApplyToTest` — temporary from via-plugin propagates as `TemporaryTransformException` through transform + fold; permanent unchanged; attribution message contains plugin + member; unknown `RuntimeException` → permanent wrapper; fold→`respond` end-to-end `UNKNOWN_SERVER_ERROR`; `OnErrorTest` with nested payload failure under `on: permanent` — no absorption.
- Release notes: behaviour change for nested payload failures (response code + absorb semantics + metric label); pre-freeze, for #12.
- One-way door: after 0.1.0, reverting to always-permanent is a contract retraction (MAJOR). Landing this *against* zero released consumers is the safe side.

### Phase S5 — `feat(spi): record context on payload scope (topic / subject / folded headers)` — **skippable; gate G1**

Decide before merging: **G1 — is issue D (header-carried schema id) or a subject-capture plugin in scope for 0.1.0/0.2.0?** If neither, skip the whole phase (additive default methods later = MINOR under any policy). If yes, land fully:

- `manipulation-spi` `payload` package: `HeaderView(String name, @Nullable ByteBuffer value)` (own type; contract stays free of kroxylicious-api), JavaDoc'd null-name/null-value rules mirroring record scope.
- `PayloadContext` default methods: `@Nullable String topic()`, `@Nullable String subject()`, `List<HeaderView> headers()` — defaults: `null` / `null` / `List.of()`; javadoc: unspecified/absent when invoked out-of-band; **folded-as-of-this-step** semantics.
- Record scope grows additive `StageInput.topic()`/`subject()` (pre-freeze); `RecordTransform` construction threads the work item's `topicName` + authenticated principal (already available where the fold and `RecordTransform` are built — the same data `subjectGuard` sees) + direction.
- `ApplyTo`'s `PayloadContext` implementation passes per-invocation values into `headers()/topic()/subject()` (fresh folded view per apply call — **never the raw wire headers**); pipeline ordering semantics documented (payload step sees headers as of its position).
- `RecordManipulationTest`-style tests: topic/subject/headers visible; headers reflect prior-step edits; out-of-band nulls; `simple()` unaffected; payload-scope tests using context stubs updated (defaults hold).
- Docs + release-notes lines (additive, minor).
- One-way door: `StageInput` surface frozen at 0.1.0 — this is the **most freeze-sensitive** item in this plan; that's why it's gated.

### Phase S6 — `feat(plugins): Chain — composite payload-scope plugin`

- `manipulation-plugins`: `Chain implements PayloadTransformService<Chain.Config>` —
  `Config { List<Step> steps; record Step(@JsonProperty(required = true) @PluginImplName(PayloadTransformService.class) String plugin, Object config) {} }` — strict binding, plugin resolved at configure.
- Behaviour: sequential per member (in configured order, sequentially with respect to the same member — the chain *is* one payload step to `ApplyTo`); member invocations stay sequentially-visible to steps before/after the chain exactly as today; first failure aborts, chain fails the member (S-B machinery wraps with attribution `chain step <k> ('<plugin>') failed for record member '<what>': …`); child returning null ⇒ permanent, attribution as above; chain configured on startup only; **cycle guard** — thread-local configure-depth counter (`> 0` ⇒ `PluginConfigurationException` with the cyclic name; cap 8) — plugin discovery itself prevents deeper structural recursion accidentally: children are resolved eagerly inside `configure`, so cycles fail fast at startup.
- Zero-marshalling actually pays off here and is documented as such: disclaimer — **reuse is only as good as the links' tag compatibility; a link reading with an incompatible codec re-encodes+parses (correct, slower)**; links should prefer the framing codecs (S7) or documented-compatible codecs; enforcer-as-first-link returns tree-carried payload (once recast lands, `plan-post.md`), downstream link reads tag-compatibly → **single decode for the whole chain**. Note honestly: enforcer-as-link returning tree-carried implies **re-encode on the I/O edge** even when unchanged — that's the accepted cost of composition (see `plan-post.md` for the decision to keep the root-scope enforcer for now).
- Docs: operator-reference (new Chain section with `ApplyTo(via: chain(...))` example; validation-first ordering guidance), plugin-author-guide (chain-link authoring: prefer returning tree-carried payloads so siblings reuse; reference-identity still means "unchanged"), release notes (new plugin).
- Tests: order, short-circuit, attribution, null-child, cycle configure failure, config-binding strictness, reuse across two links (tag-compatible JSON path) — `ChainTest`.

### Phase S7 — `feat(format-confluent): framing library module foundation`

New module (unfrozen, published with the project version), no consumers in `main` yet — fully self-contained:

- `…format.confluent.framing` — `ConfluentFraming`: `MAGIC`, `HEADER_BYTES = 5`, `read(ByteBuffer) → Frame | null` (short buffer / wrong magic ⇒ null; corrupt framing ⇒ record failure, **not** registry failure), `require(…)`, `write(int schemaId, ByteBuffer payload)` byte-exact; `Frame(int schemaId, ByteBuffer payload)` slice view; framing is **wire-only** — no registry access. Header-id framing (`HeaderSchemaIdFraming`) deliberately absent (needs X1; lands with issue D).
- `…format.confluent.registry.exception` — `RegistryContentException extends PermanentTransformException`, `RegistryUnavailableException extends TemporaryTransformException`, `SchemaResolvingException extends TemporaryTransformException` (carries `int schemaId`). (`SchemaNotFoundException` moves in `plan-validation.md` with the client.)
- `…format.confluent.validate` — `SchemaValidation`: Avro (`SchemaEntry`-based decode-validate incl. trailing-garbage assertion; `GenericDatumReader` per call), JSON (2020-12 default; `FAIL_ON_TRAILING_TOKENS`; `JsonSchemaFactory` with disallow-remote loader; no`$ref` fetch possible), both returning `List<String>` errors or throwing the content exceptions — callers pick.
- `…format.confluent.codec` — `ConfluentAvroCodec` / `ConfluentJsonCodec` implementing `PayloadCodec<GenericRecord>` / `PayloadCodec<JsonNode>`. **Codec packaging recipe:** one shared public base per encoding (`RegistryAvroCodec` / `RegistryJsonCodec`) holding all framing-agnostic logic; one final class per (framing × encoding) shell (constructor only, no logic; `tag()` final on the base, `(getClass(), id)`); **decode-affecting framing must be a class** (e.g. `AwsGlueFramingZlib` vs `AwsGlueFramingNone`), **lookup-source framing may be instance state** (e.g. `HeaderIdFraming("x-schema-id")`); parsing code is written once per encoding, never per framing. **schema-scoped instances**: `ConfluentCodecs.forSchemaId(int id, SchemaResolver resolver)` — `SchemaResolver` functional interface (`SchemaEntry resolve(int schemaId)`), so the module has **no** dependency on the HTTP client (which lives in the plugin PR and moves in `plan-validation.md`); tag = `CodecTag(ConfluentAvroCodec.class, Long.valueOf(id))`; cold-id ⇒ `SchemaResolvingException`; `write` re-encodes and re-frames byte-exactly (Avro: writer schema from the id-entry; JSON: framing only); fresh-tree `write` without provenance ⇒ `IllegalStateException` with legible message; Avro trailing-garbage enforced on read; conformance-kit tests (`PayloadCodecConformanceTest`) green; golden-wire tests approve a real framed byte array round trip.
- `SchemaEntry` **moves** here from the PR (it is codec-critical infrastructure — codecs need the Avro `Schema`); updated to the hierarchy exceptions (content/transport split, 2020-12 default, trailing garbage — retiring hand-rolled copies in the PR).
- Docs: module READMEs; `operator-reference` gains nothing yet (no user-facing surface); release notes: new module, unfrozen.
- Deliberate boundary: **no HTTP client, no cache** in this phase — they land in `plan-validation.md` V2 unchanged-ish inside the same module.

### Verification & landing (all phases)

`mvn -q verify` per phase (ITs run in-VM); no container runtime needed. Landing per repo convention (direct commits on `main`), push by the user (sandbox blocks `git push`). Each phase updated `#12` notes inline (collect in `plan-post.md`).

---

## 3. Traceability — plan.md → disposition

| plan.md item | Disposition |
|---|---|
| Phase 1 / Commits 1–3 (H1, `onAbsentMember`, H2) | **Incorporated** as Phase S2a/b/c, after S1 merge; content unchanged; paths adjusted to merged module. |
| §1.1 scope discipline ("no further manipulation-spi changes accepted") | **Superseded**: M1/S-B/T1/X1/C1/F1 land pre-0.1.0 by explicit decision. |
| §1.2 D1–D6, §2 2.1–2.8 (plugin fixes) | **Move to `plan-validation.md`** (still required; several now land *inside* `manipulation-format-confluent` instead of the plugin module). |
| §4 Phase 3 issues A(#14), B, C, D, E, F, G, H | **Move to `plan-post.md`**; A/#14 updated with new machinery (codecs exist; tags class-based; chain exists; context may exist) — its design question narrows but remains open. |
| §5 Phase 4 PR replies | **Revised** in `plan-validation.md` (the "cannot re-express" dispositions become obsolete). |
| §6 Phase 5 verification/landing | Split: per-phase verification here; final landing + release mechanics → `plan-post.md`. |
| §7 Traceability R/T items | Carried by phase; items landing in S phases marked there; plan.md itself untouched (record). |

## 4. Risks and one-way doors

- **Module merge (S1)**: freeze artifact identity — MAJOR after 0.1.0. `provided` scope must not leak to engine compile (records module keeps normal dep; verify no SPI-contract type references kroxylicious-api).
- **Exception propagation (S4)**: frozen wording; revert = MAJOR; behavioural flips (nested temporary no longer absorbed by `on: permanent`, `UNKNOWN_SERVER_ERROR` codes, metric labels) — all release-notes items. A plugin author relying on "nested permanent ⇒ wrapper" keeps working.
- **`CodecTag` (S3)**: signature break pre-freeze; after 0.1.0 immutable. **Shading hazard**: relocated copies of the framing/codec modules deopt tags silently (never corrupt) — document loudly; conformance kit cannot detect it.
- **X1 context (S5)**: `StageInput` frozen at 0.1.0 — the one phase whose absence is *free* later, and whose presence is *expensive to retrofit with changed semantics*. Hence G1.
- **Chain (S6)**: no SPI surface; risk is operator mis-ordering (validation not first) — mitigated in docs with ordering guidance; failure semantics must be documented before announcement.
- **Happy path through chains pays one extra encode** (tree-carried hand-off breaks reference-identity at link 1). Recorded explicitly; the root-scope enforcer (no recast — see validation plan) avoids it for single-plugin pipelines; chain deployment is opt-in.
- **`schemaId` signedness**: Confluent ids are int32; `Frame.schemaId` is `int` — document that codecs widen to `Long` for tags; do not "fix" to long silently.
- **Dual-registry same-JVM**: registry ids are only unique per registry instance; schemaless codecs use `null` schemaKey (fine), id-keyed codecs collide across registries — document fingerprint escape hatch (`CodecTag(ConfluentAvroCodec.class, fingerprint)` via a static factory, or accept documented constraint). Not a regression (today's `codecId` string had the same ambiguity), but write it down this time.
- **Rebase risk** for `plan-validation.md`: module merge + `payload-spi` path deletion will conflict in every doc listing modules (operator-reference, upgrading-kroxylicious, spi-compatibility, demo README). Resolve keeping `main`'s rewritten text and re-apply the PR's edits; grep sweep at the end.

## 5. Open gates

| # | Question | Owner | Default if undecided |
|---|----------|-------|----------------------|
| G1 | Land S5 (record context) in this cycle? Requires issue D or subject-capture plugin committed to 0.2.0. | Tom | **Skip** — additive MINOR later; header-framing stays deferred with the door documented open. |
| G2 | Land S7 module on `main` (no consumers yet) or on the PR branch? | Tom | **On `main`** — self-contained, tested, no consumers; keeps plugin PR reviewable. |
| G3 | 0.x semver policy rewrite ("true semver, breaks allowed in minors")? | #12 review | Keep documented 0.x-additive policy unchanged; decide holistically at release review. |
| G4 | After 0.1.0 publishes: enable japicmp (`-Dapi.compat.reference.version=0.1.0`) — wire into release process? | Release manager | Yes, activate in the 0.1.0 release commit itself. |
