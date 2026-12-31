# Plan — Post-merge mop-up and the 0.1.0 release (revised 2026-12-17, updated 2026-12-21)

**Status (2026-12-17, updated 2026-12-21):**

- **§1 landing sequence: done.** PR #15 merged on 2026-12-16 (`cad74c5`), and PR #13 is closed as
  superseded. CI is green on `main`; the living-document sweeps are clean.
- **§3 follow-on issues: filed** (#14 updated; #16–#24, plus #25–#29 from the #15 review).
- PR #30 (per-module READMEs, modular docs rendered in the build) and `aef7b65` (`dev/` process) have
  landed.
- The predecessor plans (`2026-12-record-manipulation-filter.md`, `2026-12-spi-redesign.md`,
  `2026-12-schema-registry-enforcer.md`, `2026-12-schema-registry-enforcer-revised-spi.md`) are
  complete. Their durable decisions are in `dev/adrs/0001`–`0019`, and the files are deleted.
- **Done 2026-12-17:**
  - #12's body was rewritten from §2 and §4.
  - The API-compatibility gate is disabled in CI until the freezing release (ADR 0008).
  - The stability wording in `con-stability.adoc` was corrected.
- ~~**What remains:** one unverified item from §1 (the demo — now slated for retirement and
  replacement, see below)~~ Superseded — the demo was retired and the replacement operator-verified
  with Podman (merged with #31); what remains is §4 (release decisions and mechanics) and the #12
  sync (see the 2026-12-21 update below). None of it is scheduled — 0.1.0 is cut when explicitly
  wanted.
- **Updated 2026-12-18 (owner decisions):**
  - #16 is **subsumed** by the format-module extraction work (the recast is its step 7; the benchmark
    gate dissolved with the owner's ADR 0018 supersession — now ADR 0023). It landed with #31
    (`6df5048`); close #16 at the #12 review.
  - The demo (`demo/schema-registry-enforce/`) will be **retired and replaced** by a new
    payload-scope demo (`demo/schema-registry-validate/`) — the format-module extraction plan's
    step 9, executed and operator-verified (merged with #31).
  - **0.1.0 does not freeze** — 0.x breakage is not a concern ahead of the separately-designated
    freezing release (ADR 0008 unchanged). A proper test kit and benchmarks are deferred; they will
    be done later, not at the 0.1.0 review.
  - PR #31 was re-pointed at the ADRs; the plan set was substantially reworked on
    `plan-format-modules` (presence plan, `service-factory-context` revision, format-extraction
    rework). The branch was the record.
- **Amended 2026-12-30:** module renames from the payload-pipeline-split (see
  `2026-12-payload-pipeline-split.md`): `manipulation-core` is introduced (records, SPIs, schema model,
  `SchemaValidation`); `manipulation-framing-confluent` → `manipulation-registry-confluent`;
  `manipulation-frame` is reduced to `SchemaResolution` + `Reframe`; `manipulation-schema-registry` is
  dissolved; `Deframe` is deleted — the module-rename checklist should read as the split plan's D7 map.
- **Amended 2026-12-24:** framing moves to the head — `Deframe` strips framing once and the payload carries
  the schema identity (`dev/plans/2026-12-framing-pipeline.md`, ADR 0027). The "header framing is unsupported /
  fails closed" statements in §2 above are the 0.1.0 release notes **as shipped** — they stay as the record of
  that release. The tracked follow-on **#17 (header-framed wire format) is closed by that work**
  (`framing: header` in the `Deframe` plugin; value bytes untouched on the wire); the new `manipulation-frame`
  module joins the module-list checklist there.
- **Updated 2026-12-21:**
  - **PR #31 merged (2026-12-21T00:54Z, `6df5048`)** — carrying skip-on-failure (ADR 0020), payload
    member presence (ADR 0022), format-module extraction (ADR 0023) and ADR 0021
    (`ServiceInitializationContext`). #16's recast landed as `SchemaRegistryValidate`; the
    non-gating benchmark follow-up is #40.
  - The three executed plans (skip-on-failure, payload-member-presence, format-extraction) are
    deleted in the follow-up `docs(plans)` change; their durable decisions live in ADRs
    0020/0022/0023 (git history preserves them).
  - The `demo/schema-registry-enforce/` retirement is done; `demo/schema-registry-validate/` was
    operator-verified with Podman (not CI) — see §1.
  - What remains: §4's release decisions and mechanics (0.1.0 is cut when explicitly wanted), and
    the #12 sync — #12's body carries the 2026-12-17 copy of §2; §2 was completed on 2026-12-21
    (ADR 0020, ADR 0022 and format-extraction blocks added), so the issue needs the full §2 copied
    in at the #12 review.

**Governing constraint:** 0.1.0 (issue #12) is the release boundary. It is **no longer the freezing
release** (`a835171`; ADR 0008) — the freezing release is designated separately by the project
owner. Items marked **0.1.0** block the release notes for #12; the rest is ordinary follow-on work.

This plan predates the `dev/README.md` process and keeps its original shape.

---

## 1. Landing sequence — done

1. ~~Push `schema-registry-enforcer` → update PR #15.~~ Done.
2. ~~Merge #15 into `origin/main`.~~ Done on 2026-12-16 (`cad74c5`).
3. Post-merge verification:
   - ~~CI green on `main` (all modules; in-VM ITs).~~ Done — green on every push since `cad74c5`.
   - ~~`FailClosedIT` (`"temporary"` fixture) and `SchemaRegistryEnforceIT` green.~~ Done (part of
     `verify`).
   - ~~Sweep living documents for `dependen`, `manipulation-payload-spi`, bare
     `manipulation-format-json`.~~ Done on 2026-12-17. The only hits are the intentional history line
     in `docs/spi-compatibility.adoc` and the `-jackson3` naming example.
   - ~~**Open:** the demo (`demo/schema-registry-enforce/run-demo.sh`) needs Podman (KRaft +
     `cp-schema-registry`) and is not in CI.~~ Superseded: the enforcer demo was retired and
     replaced by `demo/schema-registry-validate/` (format-module extraction step 9; merged with
     #31). The replacement was operator-verified with Podman — conformant records accepted,
     non-conformant and unframed rejected with `INVALID_RECORD` naming the step, tombstones pass —
     so there is no unverified demo outstanding.
   - ~~Close PR #13 as superseded by #15.~~ Done.
4. ~~`review1.md` / `review2.md` stay as records.~~ Superseded: both were deleted in `aef7b65`,
   fully absorbed into #15 and the follow-on issues.

## 2. Release notes for #12 — **0.1.0** (collected; canonical draft; #12's body carries the
2026-12-17 copy, which is stale — sync at the #12 review, see Status)

#12's body was copied from here on 2026-12-17 and has not been kept in step since — it lacks the
ADR 0020, ADR 0022 and format-extraction blocks below. Its one comment carries the D2 (remote
`$ref`) note. Keep the two in step: anything that lands before the release is added to both.

SPI and engine (breaking, pre-freeze):

- **Module merge (ADR 0007).** `manipulation-payload-spi` is removed. The contract packages are
  `…manipulation.spi.{record,payload,error,service}`, and `kroxylicious-api` /
  `kroxylicious-identity-api` are `provided` on `manipulation-spi`.
- **One header type.** `HeaderView` (in `manipulation.records`) is used by the engine and both
  scopes. The engine's `RecordTransform` is renamed `RecordEditor`.
- **Sealed failure hierarchy (ADR 0009).** `Category`, `category()` and the factories are removed in
  favour of `PermanentTransformException` / `TemporaryTransformException`. The metric label changes
  from `category=dependency` to `category=temporary`.
- **Exception propagation.** Nested payload-scope failures keep their category through
  `ApplyTo`/`Chain`; unknown exception types are permanent.
- **`CodecTag` (ADR 0011).** `codecId` is deleted; the record is now
  `CodecTag(Class<? extends PayloadCodec<?>>, Object schemaKey)`. The shading rule is load-bearing.
- **Record context (ADR 0012).**
  - `PayloadContext` gains `topic()`, `partition()`, `subject()` and `headers()`.
  - `StepInput` (`StageInput` before the ADR 0020 rename) gains `topic()`, `partition()` and
    `subject()` (`io.kroxylicious.identity.Subject`), plus `offset()`, `timestamp()`, `sequence()`
    and `sizeInBytes()`.
  - **`StepInput.original()` is removed** (`b0089ce`).
- **`ServiceFactory` moves** from the filter to `spi.service` (`415a674`).
  `manipulation-schema-registry` no longer depends on the filter at runtime.
- **Buffer views are independent and read-only** (`ba2adb6`). A plugin that relied on a shared
  position or on writing through a view breaks.
- **Payload trees have one owner at a time** (`60606a3`). This is a contract clarification.

The pipeline failure model (ADR 0020, breaking) — added 2026-12-18, lead with this; not yet in #12's body (see Status above):

- **`onError: passthrough` in a multi-manipulation pipeline is now scoped to the failing
  manipulation.** A record that fails manipulation A no longer loses manipulation B's edits: A
  contributes nothing (its edits are discarded, the record falls back to its state at the start of
  A's block) and the pipeline proceeds to B on the raw record. Single-manipulation pipelines are
  unchanged. (#25)
- **Steps no longer run while a failure is standing.** `transform()` is invoked only with no
  failure pending; while one is standing, `recover(failure, input)` is invoked instead. The default
  `recover` leaves the failure standing with its origin attribution unchanged; override it to
  absorb. `OnError` is now a `recover`-override absorber. (#29)
- **`StepOutcome` is sealed over exactly `StepEdit`.** Failures are signalled only by throwing or
  completing the stage exceptionally; `StepFailure` is never returnable. `StepInput.pending()` is
  deleted — there is no query for a pending failure. (#28)
- **An absorber's edit lands on top of the edits accumulated before the failure** (the degrade path
  resolves the partially-built record). Exceptions out of `recover` never displace the standing
  first-origin failure — they are logged and metered, attribution intact.
- **A drop edit ends the pipeline:** later steps are not invoked (previously they ran, and their
  edits were folded then discarded).
- **Every absorption is logged and metered:** new counter
  `manipulation.absorbed{virtual_cluster,direction,absorber,category}` — one increment per absorb,
  tagged with the absorber's configured name. Mid-pipeline absorbers such as `OnError` are now
  visible, not just the terminal policy; terminal-policy absorptions additionally remain in
  `manipulation.errors`. (#6)
- **Renames (ADR 0020):** `StageInput` → `StepInput`; `TransformInitializationContext` →
  `RecordInitializationContext`.
- **Migration:** delete any pass-through arm (`if (input.pending() …) return failure;`) — the
  default `recover` does this, and `pending()` no longer exists. Move any "edit while a failure
  stands" logic into `recover`. The degrade path is enumerative: no edit happens on a failed record
  unless some step's `recover` completes with one.

The payload member presence model (ADR 0022, breaking) — added 2026-12-21; copied into #12's body at
the release session (not yet):

- **Plugin SPI breaking:** `Payload` is sealed (`Null`/`Empty`/`Present`); `PayloadTransform` now
  yields `CompletionStage<Result<Payload>>`, and `Result` gains `Clear`. Plugin authors must handle
  the presence cases; passthrough is the norm.
- **`onAbsentMember` is removed.** Absent members — tombstones included — transit the pipeline by
  default; to fail them, prepend `FailOnNull` (`Chain[FailOnNull, …]`); to strip a null-valued
  header target, prepend `RemoveMemberOnNull`; synthesize via `SynthesizeIfNull`. No auto-conversion
  of old config — the migration table is in the user guide.
- **Behavioural correction:** header `clear` now removes valued **and** null-valued occurrences
  (matches the long-standing docs; the old code left valued siblings alone).
- **Threat-model policy change:** plugins are classed *trusted*; classpath ownership is the
  project's accepted top-level risk; untrusted-input handling is unchanged.
- Zero-copy/identity property unchanged.

The format-module extraction (ADR 0023, breaking) — added 2026-12-21 (from the retired
format-extraction plan's release-notes addenda; ADR 0023):

- **New unfrozen modules:** `manipulation-schema-model`, `manipulation-format-avro-generic`.
- **SPI additions (breaking only in addition):** `spi.payload.PayloadParser`, `ValidationProblem`,
  `ParseOptions`; new permanent exception `spi.error.SchemaConformanceException`. No existing type
  changed. (The presence plan's breaking changes are recorded above, not repeated.)
- **Breaking (unfrozen):** `SchemaEntry`, `SchemaResolvingException`, `SchemaNotFoundException`,
  `SchemaCompiler` carry `SchemaId`/`TreeType`; `SchemaCompiler` gains the two-phase contract
  (`initialize(Object)`/`create(CompilerInitialization)`); `CompilerInitialization` joins schema-model
  (opaque, value-equal). Unbound-classpath deployments are unaffected. `compile` no longer declares
  `throws RegistryContentException` — the failure contract is unrestricted.
- **Breaking (plugin replacement):** `SchemaRegistryEnforce` (record scope) is **removed**;
  validation is `SchemaRegistryValidate` (payload scope) inside `ApplyTo` on `recordKey`/`recordValue`.
  `recordMembers`/`onAbsentMember` do not exist. `Null` members pass by default (reference-identical);
  `Empty` members fail (`SchemaConformanceException`); the plugin never returns `Clear`.
  **Migration hazard, explicitly:** a *valid* configuration with no `FailOnNull` gate passes tombstoned
  members silently; `onAbsentMember: fail` ⇒ `Chain[FailOnNull, …]`; header `onAbsentMember: clear`
  ⇒ `Chain[RemoveMemberOnNull, …]`.
- **Compiler configuration (new):** `AvroSchemaCompiler` is
  `@Plugin(configType = AvroSchemaCompilerConfig.class)` — typed record; `preFlightWalk` defaults
  **on, unconditionally** (OOM opt-out, trusted profiled deployments only). Configuration binds at
  the enumerating site via `compilerDefaults` `{plugin, config}` lists (strict): filter-wide on the
  registry named service config; per-pipeline on the step (sibling of `service:`); each entry
  **replaces** the filter-wide entry **wholesale**; unnamed compilers keep the broader wiring;
  unknown/duplicate/unbindable ⇒ startup failure. Unconfigured deployments pay nothing.
  Configure-time knobs ride `ParseOptions.formatLimits` (`avro.preFlightWalk`; absent ⇒ on).
- Compilers are Kroxylicious plugins discovered by the runtime. Identical (raw type, tree type)
  capability **fails startup**; different ecosystems co-exist; the resolved map is logged;
  **token names are unique across loaded compilers**; a lone third-party compiler replaces the shipped
  one for its flavor (startup-logged only; "built-ins always win" is gone).
- **Pin:** `com.networknt:json-schema-validator` moves 1.5.9 → latest 2.x (Jackson 2 / Java 8+; 2.0.8
  at writing). The 3.x line (Jackson 3 / Java 17) is not adopted. Knock-ons: no error codes
  (`ValidationProblem.code` = `Error.getKeyword()`); messages carry no location prefix;
  `JsonSchemaFactory` → `SchemaRegistry`; dialect auto-detected (absent ⇒ 2020-12); remote `$ref`s
  remain off (now the library default); `failFast` per parse call.
- `manipulation-framing-confluent` no longer provides `org.apache.avro` or `json-schema-validator`;
  co-install the format modules.
- Explicit `avroMaxDecodedItems` without an honouring Avro compiler fails configuration. Any raw type
  whose compiled artifact is a `PayloadParser` is enforced; strictness is the installed parser's.
- `SchemaValidation` is removed. Non-conformance is data (`ValidationProblem`, bounded,
  control-escaped); by default one problem per member (at most 10); the member fails with
  `SchemaConformanceException` (permanent; not a `RegistryContentException`).
  `ValidationProblem.code` is not a metrics label.
- **Failure messages carry no payload content (owner policy, 2026-12-18):** artifacts synthesize
  `ValidationProblem.message` from the failing constraint (static description; never the validator's
  or decoder's message text); `code` is the keyword token; the RFC 6901 `locator` (property names,
  bounded, escaped) is the accepted residual. `recordErrors` and logs carry keyword + bounded,
  escaped locator — never values. See the plugin-developer guide, "What a failure message may not
  contain".

Config (breaking):

- `ApplyTo`: `absent` → `onAbsentMember` (subsequently removed with the presence rewrite —
  see the presence-model block above); `to:` → `recordMember:`; `header(<name>)` →
  `headersWithKey(<name>)`. Keywords are case-insensitive (ADR 0010).
- `ScriptedFailurePlugin`: `category: dependency|permanent` → `temporary|permanent`.
- Schema registry: `requestTimeoutMs` / `negativeCacheTtlMs` → `requestTimeout` / `negativeCacheTtl`
  (Durations); `members` → `recordMembers`; `absent` → `onAbsentMember`.

Modules and plugins:

- `manipulation-format-json` → `manipulation-format-json-jackson2` (module, artifactId and packages,
  `7571916`). `JsonPropertyDeletion` and `JsonPatchApplication` move into per-transformation packages
  (`b075a11`); plugin names are unchanged.
- **New `Chain` plugin** (ADR 0013).
- **New `manipulation-framing-confluent` module**, unfrozen (ADR 0016). Apicurio is supported via
  ccompat configuration. Legacy v2 8-byte ids and header framing are unsupported and fail closed
  (#17).
- **New `manipulation-schema-registry`** (ADRs 0017, 0023):
  - the content-vs-transport split (non-404 4xx are permanent);
  - poison cache and 404 negative caching;
  - **remote `$ref` is not resolved — call out loudly** (text in #12's comment);
  - header-framed records fail closed;
  - ~~`SchemaRegistryEnforce`~~ — deleted (ADR 0023); see the format-extraction block below.

Behaviour (from the #15 review, `f9254b1`):

- Strict JSON parsing by default, with `readFeatures` / `deserializationFeatures` overrides.
  `JsonPropertyDeletion` rejects whole-document paths and negative indices at startup.
- Decode-time header-count caps.
- Avro per-record item budget (`avroMaxDecodedItems`). Avro type errors are poison-cached.
- A step-raised `StepFailure` is re-attributed to that step.

Docs:

- `operator-reference.adoc` → `proxy-user-reference.adoc`; `plugin-author-guide.adoc` →
  `plugin-developer-guide.adoc`.
- The guides render in the build (`docs` module).
- `docs/upgrading-kroxylicious.adoc` → `dev/upgrading-kroxylicious.md`.
- The plugin-developer guide gained "Registry-compiled parsers" and "What a failure message may not
  contain" (validation artifacts never relay payload content; keyword + locator only).
- `docs/spi-compatibility.adoc` records the pre-freeze SPI additions in one section
  (`[#pre-freeze-changes]`).

## 3. Follow-on issues (tracked; not part of this plan)

| # | Issue |
|---|---|
| #14 | Cross-step codec memo — benchmark-gated |
| #16 | Recast `SchemaRegistryEnforce` as a payload plugin + benchmark suite (ADR 0018) | **Subsumed** — the recast landed as `SchemaRegistryValidate` with #31 (`6df5048`); the benchmark gate dissolved with the owner's ADR 0018 supersession (ADR 0023); the non-gating benchmark follow-up is filed as #40; close #16 at the #12 review |
| #17 | Header-framed wire format | **Closed** — landed via `dev/plans/2026-12-framing-pipeline.md` (ADR 0027): `Deframe` with `framing: header` |
| #18 | Subject/topic enforcement |
| #19 | Config naming norms (feeds #12) |
| #20 | Format-specific validator configuration |
| #21 | Metrics for the enforcer / framing module |
| #22 | Remote `$ref` allow-list — demand-gated |
| #23 | Filter-level retry/backoff for temporary failures |
| #24 | Third-party codec guide hardening (shading rule) |
| #25 | Compositional error handling — a partially edited record is not forwarded by default (from the #15 review) |
| #26 | Operator-configurable decode-time header limits (from the #15 review) |
| #27 | Registry response-body size cap (from the #15 review) |
| #28 | `StepOutcome` cannot carry an edit alongside a pending failure (needs-decision) |
| #29 | Record steps fail open by default (needs-decision) |

#25, #28 and #29 questioned ADR 0004's absorption model. **Decided** (owner sign-off granted
2026-12-18, both gates) and **implemented** — the skip-on-failure work landed with #31
(`6df5048`); the durable record is ADR 0020. #6 closed within that work (step 2).

PR #31 merged 2026-12-21 (`6df5048`), carrying all the December plans' work. The three executed
plans are deleted; git history and ADRs 0020/0022/0023 are the record. #16 is subsumed (see the
table).

## 4. Release decisions and mechanics — **0.1.0** (open; decide at the #12 review)

Decisions:

- ~~Is 0.1.0 the freezing release? If not, reconcile the japicmp gate.~~ Resolved on 2026-12-17:
  0.1.0 is not the freeze, and the gate is disabled in CI until the freezing release is tagged
  and published (ADR 0008). Enabling it means deleting the `if: ${{ false }}` line on the
  `api-compat-reference` job in `.github/workflows/ci.yml`, in the first commit after the
  freezing release. That step belongs to the freezing release, not to 0.1.0.
- **The 0.x policy (G3): decided 2026-12-18.** 0.1.0 is not the freezing release and 0.x breakage is
  not a concern ahead of it; the freezing release is designated separately (ADR 0008 unchanged —
  the japicmp gate stays disabled until then). No further decision needed at the 0.1.0 review.
- Docs publication: GitHub Pages or release-attached artifacts. The guides already render in the
  build.
- The Kafka client version matrix for the ITs.
- **A JMH benchmarks module (`manipulation-benchmarks`): deferred 2026-12-18.** A proper test kit
  and benchmarks will be done later (after this work lands), not at the 0.1.0 review; the overlap
  with #16's benchmark suite is settled by #16's subsumption above — no decision needed now.
- ~~Doc wording: `con-stability.adoc` said "Nothing is stable until the first release".~~ Fixed on
  2026-12-17: it now uses the freezing-release wording and lists all four `spi.*` packages.

Mechanics:

- Version bump `0.1.0-SNAPSHOT` → `0.1.0`; tag **and** publish together (once the gate is enabled,
  a tag without published artifacts fails CI by design); bump back to the next snapshot.
- Fresh-clone verification: an unauthenticated `mvn verify`, as a consumer would run it.
- Changelog = §2.
- The release PR deletes this plan, distilling any new decisions into `dev/adrs/`.

## 5. Explicitly not doing

- The cross-step **memo**, except under #14 with chain-deployment evidence in hand.
- Recasting the enforcer outside the format-module extraction work (ADR 0018, reopened and
  superseded by ADR 0023).
- Exposing topics at record scope beyond what ADR 0012 added — that's #18's decision.
- Anything that would require changing a contract after it has been designated frozen.
