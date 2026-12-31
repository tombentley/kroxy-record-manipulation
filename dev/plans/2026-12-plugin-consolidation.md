# Plugin/module consolidation and package regularisation

**Status:** done (2026-12-30) — all four phases executed. D7 and D8 were amended by maintainer ruling
during phase 2 so the shared edit-model internals stay in `manipulation-core` as `manipulation.core.internal`
instead of moving to the engine (see the ruling note under D7). Phase 3 moved `manipulation-path-core` into
`manipulation-core` as `manipulation.core.path` (D5) as part of the package rename. Phase 4 (regularisation
sweep) rewrote the docs/demo/README references and added the aggregator (`manipulation-plugin-parent`) and
`manipulation-docs` to `dependencyManagement`; its grep audits are clean outside `dev/plans`/`dev/adrs`, with one
deliberate exception: the `manipulation.budget.*` Micrometer metric names stay as they are (phase 1 kept them
on purpose — they are operator-facing telemetry, not packages). `mvn -B -ntp verify` is green (unit + ITs + docs);
the api-compat reference resolver reports no released version, so the gate stays inactive. The demo-rig end-to-end
smoke was not run in the execution environment (the rig hard-wires host networking; its broker was unreachable from
the build sandbox); the rig's Maven coordinates, classpath build, proxy startup and plugin discovery were verified
up to the broker hop, and the same end-to-end path is covered by the ITs. Noticed in passing: `manipulation-test-plugins`
still uses nested `Config` records (predates the D10 top-level `<Plugin>Config` convention) — left as-is, out of
phase-4 scope; the plugin-author tutorials were moved to the D10 convention inline during this phase.
**Date:** 2026-12-30
**Owner:** repository maintainer

This plan restructures the reactor from 19 modules to 12 and rewrites package names to a single
convention: **one artifact-derived common prefix per module, subpackages by role, no split
packages.** It supersedes nothing; it generalises and subsumes the module topology adopted by
`2026-12-post-merge-mop-up.md`. Where this plan and an older plan/ADR disagree on module names or
package names, this plan wins once executed; historical plans are left as they are.

## Goals

1. Fewer modules, simpler roles, acyclic interdependencies.
2. One obvious place for the published contract (`manipulation-core`), one line stating the freeze
   boundary, and mechanical enforcement that plugin (first-party) code never uses internals.
3. Package names that categorise, consistently, everywhere — following the kroxylicious convention
   (`io.kroxylicious.filter.encryption` + `io.kroxylicious.filter.encryption.config`).
4. A clear rule for where YAML-bound configuration classes live: `<module>.config`, always.

## Invariants (from the maintainer's rulings, 2026-12-30)

- **P1 — One prefix per module.** All packages in a module share a single common prefix, unique to
  that module, derived from the artifactId. Subpackages by role (`.config`, `.path`, `.validation`,
  `.redaction`, `.patchapplication`, …). No split packages. No stutters.
- **P2 — Plugins live under `manipulation-plugins/`.** A new aggregator module
  `manipulation-plugins` (packaging `pom`, artifactId `manipulation-plugin-parent`, following
  kroxylicious's `kroxylicious-filters/` / `kroxylicious-filter-parent`). Every module whose
  *deliverable* is plugin implementations is a submodule. Plugin modules:
  - may not depend on `manipulation-filter` (the host);
  - may not import `manipulation.core.internal.**` in `src/main/java` (test sources may — white-box
    tests legitimately exercise internals);
  - are otherwise free to depend on each other.
- **P3 — Config classes are public contract.** Every class deserialized from YAML by the proxy
  (anything bound by Jackson in a `services:`/`manipulations:` block, including nested sub-structures
  referenced from those) lives in a top-level class in the module's `config` subpackage, named
  `<Plugin>Config` — easy to spot, documented there. Plugin/filter implementation classes are
  `public` only because the proxy loads them by name; they are never an API ("a kind of public
  contract" applies only to the config classes).
- **P4 — `manipulation.core.internal.**`** is never public contract and never covered.
- **P5 — Freeze:** covered = all of `manipulation.core.**` **except** `manipulation.core.internal.**` (the
  module-boundary internals package; see D7 and the ruling note), including `manipulation.core.path`.
  Everything else is internal and may change in any release.
- **P6 — Engine moves to `manipulation-filter`.** The `RecordFrames` machinery is host-only; it
  leaves `manipulation-core`.
- **P7 — RecordManipulation (`FilterFactory`) and the host stay in `manipulation-filter`.**
  `ApplyTo` is a plugin and moves to the steps module (see D6).
- **P8 — Registry-confluent stays top-level** (shared infrastructure; prefix `manipulation.confluent.*`).
- **P9 — Test scaffolding stays top-level** (`manipulation-test-plugins`): not co-located with
  product plugins.

## Decisions (D)

- **D1.** Aggregator: directory `manipulation-plugins/`, artifactId `manipulation-plugin-parent`,
  packaging `pom`. Enforcement lives there (see W1–W2). Children keep their artifactIds except the
  general-purpose steps module: **`manipulation-steps`** (chosen by the maintainer; vetoed
  `manipulation-plugin-builtins` and `manipulation-builtins`). Directory:
  `manipulation-plugins/steps/`. Its plugins are the format-agnostic, general-purpose steps —
  composition and flow (`Chain`, `ApplyTo`, `OnError`, the three presence gates) vs utilitarian
  (`InjectHeader`, `SchemaValidation`); the taxonomy lives in the module README and package-info,
  not in package splits.
- **D2.** Child mapping (directory = module path, artifactId in parentheses):
  `steps/` (`manipulation-steps`) — current `manipulation-plugins` **plus** `SchemaValidation`
  (moved from `manipulation-core`, agreed in review) **plus** `ApplyTo` + `ApplyToConfig` (moved
  from `manipulation-filter`, agreed in review) **plus** `RecordMemberTarget` (from
  `manipulation-sdk`, which is folded in) **plus** the two `ApplyTo*Test` unit tests (see T1).
  `frame/` (`manipulation-frame`), `format-json-jackson2/` (`manipulation-format-json-jackson2`),
  `format-avro-generic/` (`manipulation-format-avro-generic`) — the latter three move under the
  aggregator unchanged in artifactId.
- **D3.** `manipulation-budget` folds into `manipulation-filter` as `manipulation.filter.budget`.
  Requirement IDs (FR-RES-01/02, NFR-RES-01, UC-9) move to the filter's README table, IDs unchanged.
- **D4.** `manipulation-sdk` folds into the steps module (`manipulation.plugin.steps`),
  **not** the filter, because its only consumer (the sdk grammar is used by `ApplyTo`/`ApplyToConfig`
  alone) moves there too. The unused `manipulation-core` dependency of the sdk module disappears.
- **D5.** `manipulation-path-core` moves into `manipulation-core` as `manipulation.core.path`
  (selection library; plugin-facing by audience, declared as such in package-info). Named for its
  topic, per Design B; "plugin-facing selection library" is stated in the package javadoc and in
  `spi-compatibility.adoc`; `path` is **covered** (D8/P5).
- **D6.** `ApplyTo` + `ApplyToConfig`(+nested `Via`) + `RecordMemberTarget` → steps module.
  `ApplyTo` is a `RecordTransformService` plugin and belongs under the aggregator's enforcement;
  `manipulation-filter` becomes a pure host (`RecordManipulation`, pipeline, config, budget).
- **D7.** ~~The engine moves `manipulation-core` → `manipulation-filter` as `manipulation.filter.engine`~~
  **(amended 2026-12-30, maintainer ruling, during phase-2 execution).** The engine machinery — `RecordFrames`,
  `TransformOptions`, `BatchTransform`, `RecordEditor`, `DecompressionLimitException`, plus the package-private
  machinery `BatchViewImpl`, `RecordViewImpl`, `BatchEncoder`, `AsyncTransformDriver`, `DecodeLimits`,
  `HeaderConversions`, `RecordStreamDecoder` — moves `manipulation-core` → `manipulation-filter` as
  `manipulation.filter.engine` (package-private stays package-private). **The 2026-12-30 ruling:** the
  package-private helpers the moved engine shares with the staying edit model do *not* move and do *not* become
  public API in `records`: `MemberEdits` and `BufferViews` stay in `manipulation-core` as new **public** types in
  `manipulation.core.internal` — never plugin-facing, never covered, enforced for plugins by the existing
  ImportControl (`etc/checkstyle-importcontrol-plugins.xml`, W1) and documented in `spi-compatibility.adoc` as
  excluded from coverage (external plugin authors bound by the same rule). `BatchEdit.TimestampMode` moved to
  `core.internal` as a top-level enum. The staying covered classes expose exactly the accessors the engine needs,
  public with "Internal: not part of the plugin-facing contract" javadoc: `RecordEdit.members()`,
  `BatchEdit.compression()`, `BatchEdit.timestampMode()`, `BatchEdit.transformTimestamp(long)`,
  `HeaderEdits.andThen(HeaderEdits)`. Members of covered types whose signatures expose `core.internal` types are
  internal machinery, excluded from coverage by the policy. Consequently the freeze boundary keeps **one**
  carve-out: `manipulation.core.internal.**`; `manipulation-core` is then *only* the covered surface plus that
  package.
  **Ruling note (2026-12-30):** during phase 2 it emerged that the staying edit model and the engine are
  bidirectionally coupled at the package-private level (`RecordEdit`→`MemberEdits`,
  `HeaderView`/`ResolvedRecord`→`BufferViews`, `BatchEncoder`→`BatchEdit`/`RecordEdit`/`MemberEdits`
  internals), so either the internals became public in `records` (covering them as API), the engine was
  reworked onto public API only (new covered API and a slower resolve path), or the internals moved to a
  dedicated uncovered package. The maintainer chose the third: revert D7's "no `manipulation.core.internal.**`
  left in core" consequence and keep the namespace, enforced by ImportControl in the plugins reactor (and the
  same rule for out-of-reactor plugin authors).
- **D8.** The freeze boundary in `docs/spi-compatibility.adoc` is rewritten to: covered =
  `manipulation.core.**` (all six topic packages incl. `path`) **except `manipulation.core.internal.**`**;
  everything else in the repo is internal. Freeze not yet designated — this only decides what the freeze
  *will* cover.
- **D9.** Prefixes (module → packages), per P1:

  | Module | Packages |
  |---|---|
  | manipulation-core | `manipulation.core.record` (views/edit model/outcome types), `manipulation.core.payload` (Payload/Result/codecs/parsers/transforms/contexts), `manipulation.core.schema` (compilers/tree types/entry/ids/`SchemaCompilers`), `manipulation.core.error` (9 exceptions + `StepFailure`), `manipulation.core.service` (ServiceFactory/initialization), `manipulation.core.path` — plus `manipulation.core.internal` (uncovered module-boundary internals, D7 ruling) |
  | manipulation-filter | `manipulation.filter` (host machinery), `manipulation.filter.engine` (engine, D7), `manipulation.filter.config` (YAML), `manipulation.filter.budget` |
  | manipulation-steps | `manipulation.plugin.steps`, `manipulation.plugin.steps.config` (ApplyToConfig, InjectHeaderConfig, OnErrorConfig, ChainConfig, FailOnNullConfig, RemoveMemberOnNullConfig, SynthesizeIfNullConfig, SchemaValidationConfig) |
  | manipulation-frame | `manipulation.plugin.frame` (SchemaResolution, Reframe, FramingSupport), `manipulation.plugin.frame.config` (SchemaResolutionConfig, ReframeConfig) |
  | manipulation-format-json-jackson2 | `manipulation.plugin.json.jackson2` (+ `.patchapplication`, `.propertydeletion`, `.path` (JsonPathBinding), `.validation` (JsonDomainValidation)), `manipulation.plugin.json.jackson2.config` (ReadJsonConfig, WriteJsonConfig, JsonSchemaCompilerConfig, JsonPatchApplicationConfig, JsonPropertyDeletionConfig, JsonDomainValidationConfig) |
  | manipulation-format-avro-generic | `manipulation.plugin.avro.generic` (+ `.path` (AvroPathBinding, AvroSchemaEnumeration), `.validation` (AvroDomainValidation), `.redaction` (AvroRedaction)), `manipulation.plugin.avro.generic.config` (ReadAvroConfig, WriteAvroConfig, AvroSchemaCompilerConfig, AvroDomainValidationConfig, AvroRedactionConfig) |
  | manipulation-validation-check | `manipulation.validation.check.*` (unchanged) |
  | manipulation-registry-confluent | `manipulation.confluent.framing`, `manipulation.confluent.registry`, `manipulation.confluent.config` (SchemaRegistryClientFactoryConfig(+nested `CompilerDefault`)) |
  | manipulation-test-plugins | `manipulation.testplugins.*` (unchanged) |
  | manipulation-it, docs | no main sources |

- **D10.** Config classes are moved out of plugin classes (nested `Config` records → top-level
  `<Plugin>Config` in `.config`), `@Plugin(configType = …)` updated accordingly; YAML blocks move
  with them (javadoc is the contract and travels with the class). Nested sub-structures that are
  part of the bound shape stay nested inside the owning `*Config` class (e.g. `ApplyToConfig.Via`,
  `JsonDomainValidationConfig.Validation/SubCheck`, `AvroRedactionConfig.Mask`).

## Execution order (four phases, one PR each, green build per PR)

### Phase 1 — module economy (moves; FQCNs change where noted)

1. `manipulation-budget` → `manipulation-filter` (`manipulation.filter.budget`; manifests/pom deleted;
   `dependencyManagement` and reactor updated; FR-RES/NFR-RES/UC-9 rows moved into filter README).
2. Create aggregator `manipulation-plugins/` (`manipulation-plugin-parent`, pom packaging). Build
   enforcement added here (W1–W2). Move current `manipulation-plugins/` → `steps/` child
   (artifactId `manipulation-steps`), packages → `manipulation.plugin.steps(.config)`.
3. Move `ApplyTo`, `ApplyToConfig`, `RecordMemberTarget` from `manipulation-filter`/`manipulation-sdk`
   into steps (packages rewritten per D9). Delete `manipulation-sdk` module + README.
4. Move `SchemaValidation` (+ its `META-INF/services` entry) from `manipulation-core` → steps.
5. Move `manipulation-frame` under aggregator; packages → `manipulation.plugin.frame(.config)`.
6. Merge `manipulation-json-path` + `manipulation-json-validate` → `manipulation-format-json-jackson2`
   (packages `.path`, `.validation`), which moves under aggregator; packages → `manipulation.plugin.json.jackson2.*`.
7. Merge `manipulation-avro-path` + `manipulation-avro-validate` + `manipulation-avro-mask` →
   `manipulation-format-avro-generic` (packages `.path`, `.validation`, `.redaction`), under aggregator;
   packages → `manipulation.plugin.avro.generic.*`.
8. `manipulation-registry-confluent`: flatten packages to `manipulation.confluent.framing` /
   `manipulation.confluent.registry`; `SchemaRegistryClientFactory.Config` (+`CompilerDefault`)
   → `manipulation.confluent.config.SchemaRegistryClientFactoryConfig`.
9. Delete stale `manipulation-schema-registry/target/` (dissolved module's leftovers).
10. Rewrite every `META-INF/services/*` to the new FQCNs of implementation classes.

### Phase 2 — engine to filter (D6/D7) — done (2026-12-30)

1. ~~Move the 14 engine files~~ **(amended, see D7 ruling)** Moved the twelve engine files —
   `RecordFrames`, `TransformOptions`, `BatchTransform`, `RecordEditor`, `DecompressionLimitException`,
   `BatchViewImpl`, `RecordViewImpl`, `BatchEncoder`, `AsyncTransformDriver`, `DecodeLimits`,
   `HeaderConversions`, `RecordStreamDecoder` — `manipulation-core` → `manipulation-filter` as
   `manipulation.filter.engine`; nine tests moved with them. `MemberEdits` and `BufferViews` went to the new
   `manipulation.core.internal` package in `manipulation-core` instead; `BatchEdit.TimestampMode` was extracted
   there as a top-level enum. Package-private stayed package-private; no logic changes (three covered classes
   gained public internal accessors); license-header exclusion paths updated; the `manipulation-core` test-jar
   needs were unchanged.
2. `manipulation-core` after this phase contains only covered types plus the uncovered
   `manipulation.core.internal` package (the boundary the engine and the edit model share).

### Phase 3 — core regularisation (Design B, D9)

1. Rename packages: `records` → `core.record`; `spi.payload` → `core.payload`; `spi.record` folds
   into `core.record`; `spi.error` + `schema.model.exception` → `core.error`; `schema.model` →
   `core.schema`; `spi.service` → `core.service`; `path.core` → `core.path`. StepOutcome/StepEdit →
   `core.record`; StepFailure → `core.error`. Package-info rewritten mirroring Design B topic style
   (mixed kinds, topic-scoped audience statements).
2. `spi-compatibility.adoc` rewritten: covered = `manipulation.core.**` except `core.internal.**`
   (which survives from phase 2 — see D7/P5); `path` covered; kroxylicious-api comparison wording fixed.
3. Parent pom: `api.compat.skip=false` stays on `manipulation-core` **only**; module-list comment
   (SPI freeze block) rewritten.

### Phase 4 — regularisation sweep (mechanical, build-enforced)

1. Reactor/`<modules>`, `dependencyManagement` (all artifacts incl. aggregator), per-module poms.
2. Root `pom.xml` license-plugin include/exclude paths (they pin FQCNs/paths — split between Core's
   new paths and filter's `engine/` paths), checkstyle custom-check suppressions (if path-based),
   spotbugs excludes.
3. `README.md` (root) modules table; `AGENTS.md` module list; `docs/*.adoc` (~46 refs + package-name
   refs like `manipulation.spi.payload.Payload` → `manipulation.core.payload.Payload`);
   `demo/rig` + `demo/README.md` classpath jar list; CI workflow; `docs/` module READMEs.
4. grep audits (must all be empty): old package prefixes
   (`manipulation.spi.`, `manipulation.records.`, `manipulation.schema.model.`, `manipulation.path.core.`,
   `manipulation.budget.`, `manipulation.sdk.`, `manipulation.plugins.`, `manipulation.frame.`,
   `manipulation.framing.confluent.`, `manipulation.format.json.jackson2.`, `manipulation.format.avro.generic.`,
   `manipulation.avrovalidate`, `manipulation.jsonvalidate`, `manipulation.avromask`, `manipulation.json.jackson2.`,
   `manipulation.json.path.`, `manipulation.avro.path.`), old module names in `pom.xml`/docs/CI/demo.
5. Final verification: `mvn -B verify` (unit + ITs + docs build), demo-rig smoke, `api-compat` dry-run.

## Build enforcement (W, lands in Phase 1.2, i.e. with the aggregator)

- **W1.** `manipulation-plugin-parent` configures checkstyle `ImportControl`
  (`etc/checkstyle-importcontrol-plugins.xml`; `<disallow pkg="io.github.tombentley.kroxylicious.manipulation.core.internal">`),
  applied to `src/main/java` of the four children only. Test sources are deliberately not banned
  (white-box access).
- **W2.** Aggregator also carries enforcer `bannedDependencies`: exclude
  `io.github.tombentley.kroxylicious.manipulation:manipulation-filter` at compile/runtime scope —
  plugins must not depend on the host. (`manipulation-filter` may test-depend on plugin modules;
  existing direction, unchanged.)
- **W3.** Core **test-jar** conformance kit stays out of `manipulation.core.internal.**`
  (it does not exist in core's main tree; the kit's package must remain e.g. under
  `manipulation.core.testing`) so format modules' tests may use it under W1.

## Test placement (T)

- **T1.** `ApplyToTest` + `ApplyToFramingTest` (import only `ApplyToConfig`, `RecordMemberTarget`)
  move to the steps module. `ApplyToBridgeFilterTest`, `ApplyToRecordContextTest` (instantiate
  `RecordManipulationFilter`) **stay in `manipulation-filter`**, which test-depends on the steps
  artifact (it already test-depends on the plugin modules). Same for `RecordManipulationTest`,
  `SchemaValidationGateTest`, `SchemaValidationBatchTest`, `RecordManipulationConfigBindingTest`.
- **T2.** All other unit tests move with their classes. Engine tests move to `manipulation-filter`
  in Phase 2. `manipulation-it` needs no source changes (it depends on `manipulation-filter` +
  plugins as before).
- **T3.** `ChainTest`'s Jackson2 codec usage in steps-module tests stays legal: test-scope dep on
  `manipulation-format-json-jackson2` is permitted (already the case via `manipulation-plugins`).

## `META-INF/services` after the move (implementation-class FQCNs)

| Registration (under `META-INF/services/`) | Implementation class |
|---|---|
| `io.kroxylicious.proxy.filter.FilterFactory` | `manipulation.filter.RecordManipulation` (unchanged package) |
| `…spi.record.RecordTransformService` | `manipulation.filter.ApplyTo` → `manipulation.plugin.steps.ApplyTo` |
| `…spi.payload.PayloadTransformService` | steps: `manipulation.plugin.steps.{Chain,FailOnNull,RemoveMemberOnNull,SynthesizeIfNull,SchemaValidation}`; formats: `manipulation.plugin.json.jackson2.{ReadJson,WriteJson,patchapplication.JsonPatchApplication,propertydeletion.JsonPropertyDeletion}`, `manipulation.plugin.avro.generic.{ReadAvro,WriteAvro}`; frame: `manipulation.plugin.frame.{SchemaResolution,Reframe}` |
| `…schema.SchemaCompiler` | `manipulation.plugin.avro.generic.AvroSchemaCompiler`, `manipulation.plugin.json.jackson2.JsonSchemaCompiler` |
| `…spi.service.ServiceFactory` | `manipulation.confluent.registry.SchemaRegistryClientFactory` |

Exact old→new FQCNs are enumerated during execution by rewriting the services files; the build
fails on any stale reference (plugin resolution tests cover this).

## Costs & risks

- ~250 files move packages; 46+ doc references rewrite; license-plugin paths are the fiddliest
  part (FQCN-derived). All is mechanical; risk is missed references — mitigated by the grep audits
  (Phase 4.4) and normal verification.
- Freeze-boundary text changes (D8) touch fulfilment-level docs; **designation of the freeze
  itself remains the project owner's unmade decision** — this plan does not freeze anything.
- No behavioural changes intended anywhere; JFR/behaviour of builds unchanged.
- Estimated effort: 3–6 focused days including verification and docs sweep.

## Acceptance criteria

- `mvn -B verify` green (unit + ITs); docs AsciiDoctor build green; demo-rig smoke green.
- `grep -r` finds no old prefixes/names outside `dev/plans`, `dev/adrs` (which are historical).
- `manipulation-plugins/` subtree passes ImportControl; `manipulation-filter` imports the engine freely (it owns it).
- `docs/spi-compatibility.adoc` states exactly the D8 boundary.
