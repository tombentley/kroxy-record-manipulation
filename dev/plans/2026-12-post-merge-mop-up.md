# Plan — Post-merge mop-up and the 0.1.0 release (revised 2026-12-17, updated 2026-12-18)

**Status (2026-12-17, updated 2026-12-18):**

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
- **What remains:** one unverified item from §1 (the demo — now slated for retirement and
  replacement, see below), and the release decisions and mechanics (§4). None of it is scheduled —
  0.1.0 is cut when explicitly wanted.
- **Updated 2026-12-18 (owner decisions):**
  - #16 is **subsumed by `2026-12-format-extraction.md`** (the recast is its step 7; the benchmark
    gate dissolved with the owner's ADR 0018 supersession). Close or re-scope #16 when that plan's
    step 7 lands.
  - The demo (`demo/schema-registry-enforce/`) will be **retired and replaced** by a new
    payload-scope demo (`demo/schema-registry-validate/`) per the format-extraction plan's
    step 9. The existing unverified demo stands until then.
  - **0.1.0 does not freeze** — 0.x breakage is not a concern ahead of the separately-designated
    freezing release (ADR 0008 unchanged). A proper test kit and benchmarks are deferred; they will
    be done later, not at the 0.1.0 review.
  - PR #31 was re-pointed at the ADRs; the plan set has since been substantially reworked on
    `plan-format-modules` (presence plan, `service-factory-context` revision, format-extraction
    rework). The branch is the record.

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
   - **Open:** the demo (`demo/schema-registry-enforce/run-demo.sh`) needs Podman (KRaft +
     `cp-schema-registry`) and is not in CI. It has not been run since #15, which moved
     `ServiceFactory` and changed config spellings. Someone with Podman needs to run it — or wait
     for its retirement: the format-extraction plan (step 9) replaces it with a new
     `demo/schema-registry-validate/` demonstrating the payload-scope validation path.
   - ~~Close PR #13 as superseded by #15.~~ Done.
4. ~~`review1.md` / `review2.md` stay as records.~~ Superseded: both were deleted in `aef7b65`,
   fully absorbed into #15 and the follow-on issues.

## 2. Release notes for #12 — **0.1.0** (collected; copied into #12's body on 2026-12-17)

#12's body now carries this list as its draft release notes, and its one comment carries the D2
(remote `$ref`) note. Keep the two in step: anything that lands before the release is added to both.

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

The pipeline failure model (ADR 0020, breaking) — added 2026-12-18, lead with this:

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

Config (breaking):

- `ApplyTo`: `absent` → `onAbsentMember`; `to:` → `recordMember:`; `header(<name>)` →
  `headersWithKey(<name>)`. Keywords are case-insensitive (ADR 0010).
- `ScriptedFailurePlugin`: `category: dependency|permanent` → `temporary|permanent`.
- Schema registry: `requestTimeoutMs` / `negativeCacheTtlMs` → `requestTimeout` / `negativeCacheTtl`
  (Durations); `members` → `recordMembers`; `absent` → `onAbsentMember`.

Modules and plugins:

- `manipulation-format-json` → `manipulation-format-json-jackson2` (module, artifactId and packages,
  `7571916`). `JsonRemoveProperties` and `JsonApplyPatch` move into per-transformation packages
  (`b075a11`); plugin names are unchanged.
- **New `Chain` plugin** (ADR 0013).
- **New `manipulation-framing-confluent` module**, unfrozen (ADR 0016). Apicurio is supported via
  ccompat configuration. Legacy v2 8-byte ids and header framing are unsupported and fail closed
  (#17).
- **New `manipulation-schema-registry` / `SchemaRegistryEnforce`** (ADRs 0017, 0018):
  - the content-vs-transport split (non-404 4xx are permanent);
  - poison cache and 404 negative caching;
  - **remote `$ref` is not resolved — call out loudly** (text in #12's comment);
  - header-framed records fail closed.

Behaviour (from the #15 review, `f9254b1`):

- Strict JSON parsing by default, with `readFeatures` / `deserializationFeatures` overrides.
  `JsonRemoveProperties` rejects whole-document paths and negative indices at startup.
- Decode-time header-count caps.
- Avro per-record item budget (`avroMaxDecodedItems`). Avro type errors are poison-cached.
- A step-raised `StepFailure` is re-attributed to that step.

Docs:

- `operator-reference.adoc` → `proxy-user-reference.adoc`; `plugin-author-guide.adoc` →
  `plugin-developer-guide.adoc`.
- The guides render in the build (`docs` module).
- `docs/upgrading-kroxylicious.adoc` → `dev/upgrading-kroxylicious.md`.

## 3. Follow-on issues (tracked; not part of this plan)

| # | Issue |
|---|---|
| #14 | Cross-step codec memo — benchmark-gated |
| #16 | Recast `SchemaRegistryEnforce` as a payload plugin + benchmark suite (ADR 0018) | **Subsumed** by `2026-12-format-extraction.md` — the recast is its step 7, and the benchmark gate dissolved with the owner's supersession of ADR 0018; close or re-scope to the plan's non-gating benchmark follow-up once step 7 lands |
| #17 | Header-framed wire format |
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

#25, #28 and #29 question ADR 0004's absorption model. **Decided** by
`dev/plans/2026-12-skip-on-failure.md` (owner sign-off granted 2026-12-18, both gates); its steps
1–5 land before the presence plan's `ApplyTo` rewrite. #6 closes within it (step 2).

PR #31 was re-pointed at the ADRs (the `2026-12-spi-redesign.md` citation is gone). The plan set
has since been substantially reworked on `plan-format-modules`; the branch is the record. #16 is
subsumed (see the table).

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
- Recasting the enforcer outside the format-extraction plan (ADR 0018, reopened and superseded
  there).
- Exposing topics at record scope beyond what ADR 0012 added — that's #18's decision.
- Anything that would require changing a contract after it has been designated frozen.
