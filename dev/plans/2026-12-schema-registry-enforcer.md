# Plan — PR #13 (Schema registry enforcer) amalgamated with the pre-freeze SPI changes

**Superseded by `2026-12-spi-redesign.md` (SPI redesign, landed 2026-12-15), `2026-12-schema-registry-enforcer-revised-spi.md` (PR #13 reworked on the revised SPI — landed on branch `spi+validation`, PR #15) and `2026-12-post-merge-mop-up.md` (post-merge mop-up). Phases 1–2 landed as `2026-12-spi-redesign.md`'s S2 (re-sequenced after the S1 module merge); Phase 3 items are tracked as issues; Phases 4–5 were revised in those plans. Kept as the record; do not execute from this file.**

**Status:** proposed; nothing implemented. The two source reviews and this plan are working documents, not yet committed.
**Sources:** `review1.md` (design review, Tom's review ignored) and `review2.md` (Tom's review, triaged 2026-12-14, decisions recorded there). This document amalgamates them; item ids `R#` (review1) and `T#` (review2) are used throughout so the two sources remain traceable. Where both reviews describe the same item it is merged once (see traceability).
**Reviews stay as written.** `review1.md` / `review2.md` are the record; do not rewrite them. `2026-12-record-manipulation-filter.md` is the long-running project plan; this file is the PR-landing plan.

**PR state (2026-12-14):** #13 open, branch `schema-registry-enforcer`, head `6f5edd5` (`c111dce` feat + `6f5edd5` docs), base `main` at `f1c260e`. Worktrees at `/tmp/pr13` and `/tmp/shared/kroxy-pr13` both sit at `6f5edd5`. Adds new module `manipulation-schema-registry`, demo, docs, ITs. 36 tests green as of review1.

**Namespaces after the 2026-12-15 restructure (supersedes path references below):** the two SPI packages were nested — `io.github.tombentley.kroxylicious.manipulation.spi.record` (record-scope contract), `io.github.tombentley.kroxylicious.manipulation.spi.payload` (payload-scope contract) and `io.github.tombentley.kroxylicious.manipulation.spi.error` (the sealed `TransformException` hierarchy, both cases `non-sealed`); `HeaderView` moved to `manipulation.records` and is now the single header type used by the engine and both scopes; the engine's `RecordTransform` was renamed `RecordEditor`; the filter's config-type `ApplyToConfig` stayed top-level next to `ApplyTo`; the `manipulation-records`/`manipulation-spi` module split stays. Where this plan names an old path, read it against that layout.

**Governing constraint:** the freezing release has not been designated, so the SPI surface, config keys and metric labels are not frozen. `docs/spi-compatibility.adoc` will freeze the public API of `manipulation-records` and `manipulation-spi` (packages `io.github.tombentley.kroxylicious.manipulation.spi.record`, `io.github.tombentley.kroxylicious.manipulation.spi.payload` and `io.github.tombentley.kroxylicious.manipulation.spi.error`) from the freezing release onward — **no removals, no renames, no signature changes except in a MAJOR release** — and the japicmp api-compat gate enforces exactly that once active (it is inert today because it activates only via `-Dapi.compat.reference.version=<released-version>` and nothing is published yet). The 0.x line is *not* treated as "anything may change". This is the only window in which the Phase 1 changes are legal without a MAJOR bump; they must land before #12.

**Execution order (deliberate):**

1. **Phase 1 — `main`:** three foundational changes land first, in three commits: (a) the sealed `TransformException` hierarchy (carries the `dependency` → `temporary` rename), (b) `ApplyTo` `absent` → `onAbsentMember`, (c) the unified member-target grammar (`recordMember`/`recordMembers`).
2. **Phase 2 — PR branch:** rebase `schema-registry-enforcer` onto the renamed `main`, then the PR-side fixes and tests.
3. **Phase 3 — issues:** everything big-ticket or plugin-feature work is filed, not done here.
4. **Phase 4 — PR replies:** per-comment dispositions once scope is confirmed.
5. **Phase 5 — verification and landing.**

**Scope discipline:** this plan accepts exactly three foundational changes as in-scope pre-PR work (the hierarchy, the `onAbsentMember` rename, the member-target grammar). Everything else SPI-level is either (a) plugin-side work carried in this PR, or (b) deferred to an issue in Phase 3. No further `manipulation-spi` changes are accepted.

**Landing mechanics note:** `git push` is blocked in the osbx sandbox; landing (push of `main`, push/force-push of the PR branch) has to be done by the user, or an environment with push rights. Everything else (commits, rebase, builds, tests) can be done inside.

---

## 1. Decisions

### 1.1 Decisions taken (binding) — triage session (from review2) and this session (H1, H2)

| # | Decision |
|---|----------|
| T8/R5 | `absent` → **`onAbsentMember`** everywhere: this plugin **and** `ApplyTo`. `ApplyTo` keeps `skip\|fail\|clear`; this plugin keeps `skip\|fail`. The Java enum may stay internal (`Absent`/`AbsentPolicy`). |
| T9 | ~~`TransformException.Category.DEPENDENCY` → `TEMPORARY`, factory rename, metric label~~ — **superseded by H1** (this session): the rename rides in the hierarchy change. Metric label becomes `temporary` either way; `OnError`'s `on: permanent\|any` still unaffected. Rejected alternatives: `transient` (keyword echo), enumerate-causes taxonomy (churn), keeping `dependency` with a documented asymmetry (rejected by Tom). |
| H1 | **Sealed `TransformException` hierarchy (decided 2026-12-14, this session).** `TransformException` becomes `abstract sealed`, `permits PermanentTransformException, TemporaryTransformException`; both cases **`non-sealed`** so plugins can subclass them (e.g. `RegistryUnavailableException extends TemporaryTransformException`); constructors `(String)` and `(String, Throwable)` public on the cases; root constructor package-private. The **`Category` enum and `category()` are dropped** — the type is the single source of truth; call sites use `instanceof` (or one internalised label helper). Rationale: plugins get structure beyond the bare message; the filter (and `OnError`/pipeline/ProduceShortCircuit internals) decides retry by type, enabling a future filter-level retry/backoff for temporary failures; symmetric with the sealed `StepOutcome` precedent. The two cases are frozen public API from the freezing release with exactly this subclassing contract (additive to extend, never to add a third case without a MAJOR). |
| T7 | ~~`members` stays for now; rename deferred to the naming-norms issue~~ — **superseded by H2** (this session): member-target grammar decided and implemented now. |
| H2 | **Unified member-target grammar (decided 2026-12-14, this session, pre-merge of Rob's branch).** Keys `recordMember` (exactly-one) / `recordMembers` (list). Values `recordKey`, `recordValue`, `headersWithKey(<name>)` — exact, case-sensitive, parenthesis-free; selects *every* header with the name including null-valued (same semantics as today's `header(<name>)`). A `headersWithKeyMatching(<regex>)` value is a possible later addition via per-function args (see the envelope rule). **Two-level grammar:** a generic envelope `IDENT(args?)` parsed once, plus per-function arity/argument rules (zero args for `recordKey`/`recordValue`; one exact name for `headersWithKey`) — the envelope never changes when functions are added. Implementation: one shared type `RecordMemberTarget` in **`manipulation-sdk`** (chosen over a new leaf module; sdk is unconsumed today, sdk → spi payload package only, no freeze — the spi-compat freeze covers records and the spi packages only), with `@JsonCreator(DELEGATING)`/`@JsonValue` round-trip and `@JsonIgnoreProperties`-free strict binding. Consumers: `manipulation-filter` — `ApplyTo.to` becomes **`recordMember`** (required, exactly one); PR plugin — `SchemaRegistryEnforce.members` becomes **`recordMembers`** (list, default `[recordValue]`) and binds `List<RecordMemberTarget>` directly; the hand-rolled `Target` parser and the plugin's `Member` string-switch are deleted. `recordMembers: []`, unknown entries, blank/paren-laden header names are rejected at bind; keyword case-insensitive; keywords `recordKey`/`recordValue`/`headersWithKey`. Settles the member-target axis; issue B re-scoped. Pre-freeze; #12 release notes. |
| — | Pre-freeze hard breaks are fine; no compatibility shims. Binder is strict, so old keys now fail at startup — intended. Entries for #12's release notes. |

### 1.2 Open calls — recommendations; confirm before Phase 2 starts

| # | Question (source) | Recommendation |
|---|-------------------|----------------|
| D1 | Should registry-*content* failures (unparseable/uncompilable schema held by the registry) be cached for `negativeCacheTtl` as "poison" entries, or re-fetched per record? (T11 sub-decision; mirrors R7.) | **Yes — poison-cache them**, reusing `negativeCacheTtl` and the same LRU bound (`maxCacheEntries`); a hot topic referencing an immutable-but-broken id must not re-fetch and re-compile per record. Behaviour change, but fail-closed and bounded. Pin with a test (Phase 2.2/2.7). Rejected alternative: re-check every record (thundering-herd on an immutable failure). |
| D2 | Remote `$ref` policy for JSON schemas compiled at fetch time (R3). Currently networknt's loader chain will resolve `$ref` URLs over HTTP with no timeout and no allow-list, on the record path. | **Disallow by default**: build the `JsonSchemaFactory` with a disallow-remote loader (networknt 1.5.9 disallow-loader/URL-map equivalent; confirm exact API at implementation). A schema that needs remote refs fails closed as a *content* failure (permanent / `INVALID_RECORD`) with no outbound request. **Behaviour change** — before this, such schemas worked if the URL was reachable. Allow-listing remote refs, if ever wanted, is its own feature (issue G). Pin with a MockRegistry-served remote-`$ref` test asserting zero outbound requests. At minimum, docs must state the behaviour either way (R3 "at minimum document this"). |
| D3 | Non-404 4xx (400/401/403) from the registry: content (permanent) or transport (temporary)? (T11, my extension of Tom's question.) | **Permanent.** Deterministic until the registry/config/credentials change; fail-closed and honest; matches the content/transport split. Note 401/403 in proxy-user-reference so Proxy Users see auth misconfigs as `INVALID_RECORD`, not retriable. |
| D4 | How much of the blocking-fetch rework lands now vs later (R6). | **Land it in this PR** (Phase 2.5). One of review1's four must-fix items, and `plugin-developer-guide` ("Never block the assembly thread...") explicitly forbids the current shape; on the produce path this hurts exactly when the registry is sick. It is mechanical and needs no SPI change. If Tom wants the PR minimal anyway, the floor is a double-checked `synchronized` around the fetch (stops the stampede; still blocks the thread) — but that is a stopgap, not the fix, and should be called out as such in the PR. |
| D5 | Phase 1 landing shape: direct commits on `main` (repo convention — see `f1c260e`, `cd44420`) vs a sibling PR for the renames. | **Direct commits on `main`**, three commits, then push. The PR branch rebases on the result. If a reviewed change is preferred, branch `pre-freeze-spi-renames` and merge it — the rest of the plan is unchanged. |
| D6 | `GenericDatumReader` caching for Avro checks: review1 (R4) asks to cache it; but `GenericDatumReader` is **not thread-safe** for concurrent `read()` calls, and steps run on a shared executor. | **Do not naively cache.** Keep per-record construction; add a short comment saying *why* (thread-safety), and fix the javadoc claim (Phase 2.3). If allocation ever shows up in a profile, the correct shape is a thread-local reader inside `SchemaEntry` — its own change, with a test. |

### 1.3 Consciously accepted (not re-litigated)

- The flat `recordMembers: [...]` / scalar `onAbsentMember` config shape. review1 (R5) flagged the member shape as the one decision hard to change later; it is now settled for this release by H2: flat list, uniform grammar (`recordKey`/`recordValue`/`headersWithKey(<name>)`), `onAbsentMember` scalar. Review1's structured-list shape question (`recordMembers: [{recordValue: {onAbsentMember: fail}}]`-style per-member policy) is deliberately **not** adopted now — it goes to the norms issue B alongside the remaining axes. Silent drift is what we avoid by having written both down.
- Warn-only / shadow mode (`onNonConform: pass`) and per-member absent policies are *not* added now; docs are written so they are pure additions later (unsupported types stay hard-fail; fail-closed is documented).
- The two reviews' disagreement on nothing material: both converge on the broken-registry-content categorisation fix (R7 ≡ T11), the javadoc decode-cost fix (R4 ⊃ T13), and the members/absent territory (R5 ≡ T7+T8). Merged once each below.
- The sealed `TransformException` hierarchy (H1) is accepted, not deferred: it is the only change whose cost is lower now than after #12 publishes — it touches exactly the call sites the rename already rewrites, and it must precede the PR rebase so the plugin rebases onto it once. The retry/backoff behaviour it enables is *not* part of this plan; it is issue H (Phase 3).
- The unified member-target grammar (H2) is accepted now rather than at the norms issue: `members: [value]` would otherwise become the second spelling of member selection and get renamed again after #12. Supersedes the triage's "`members` stays" deferral (T7 → H2). The bare `key`/`value` spellings were rejected in favour of `recordKey`/`recordValue` for project-wide uniformity; the `OnError.Substitute` boolean axis and `InjectHeader`'s `key`/`value` (a header name and header payload, not member selection) are deliberately untouched.

---

## 2. Phase 1 — `main`: three foundational changes (land first)

Three commits. No functional change beyond the hierarchy/`temporary` rename (Commit 1), the `onAbsentMember` rename (Commit 2) and the member-target grammar (Commit 3). Do **not** touch `review1.md`/`review2.md`/`2026-12-schema-registry-enforcer.md` mentions (they are records; update only living docs).

### Commit 1 — `refactor(spi)!: sealed TransformException hierarchy — permanent/temporary failure cases`

Supersedes the plain `dependency` → `temporary` rename (H1/T9): the rename happens *through* the hierarchy, so the same call sites are rewritten once. Net API change: `TransformException` gains two public non-sealed subclasses; `Category` and `category()` disappear; factories `permanent(...)`/`dependency(...)` disappear (plugin code constructs the case classes directly). The metric label becomes `temporary`. `ScriptedFailurePlugin`'s user-facing `category: permanent|temporary` values must rename in lockstep.

New file layout in `manipulation-spi/.../spi/error/` (same package):

```java
public abstract sealed class TransformException extends RuntimeException
        permits PermanentTransformException, TemporaryTransformException {
    TransformException(String message, Throwable cause) { super(message, cause); }
}

public non-sealed class PermanentTransformException extends TransformException {
    public PermanentTransformException(String message) { super(message, null); }
    public PermanentTransformException(String message, Throwable cause) { super(message, cause); }
}
public non-sealed class TemporaryTransformException extends TransformException { /* same shape */ }
```

Call-site changes (the rename's footprint, mechanical):

- `manipulation-spi/.../spi/error/TransformException.java` — replace enum + factories with the three classes above (`TransformException` javadoc: abstract, sealed, permits exactly the two cases; nothing else may extend it; extend a case instead). Delete `Category`, `category()`, `permanent(...)`, `dependency(...)`.
- New: `PermanentTransformException.java`, `TemporaryTransformException.java` — same package (`spi.error`); javadoc each ("not attributable to the record…", what the filter does with it today: `INVALID_RECORD`/`UNKNOWN_SERVER_ERROR` under `respond`; that retry/backoff is the filter's policy to make later — issue H).
- `manipulation-spi/.../spi/record/StepFailure.java` — javadoc if it names the factories; `cause` type unchanged.
- `manipulation-spi/.../spi/record/StepOutcomeTest.java`, `.../spi/error/TransformExceptionTest.java` — rewrite around the cases: factories gone; assert `instanceof PermanentTransformException`/`TemporaryTransformException`; retain message/cause propagation tests.
- `manipulation-filter/.../RecordManipulationFilter.java` — `DEPENDENCY_CATEGORY` → internalised label logic or `TEMPORARY_CATEGORY` replaced by a single `categoryLabel(Throwable)` helper: `instanceof PermanentTransformException ? "permanent" : "temporary"` (filter internals and metric share it). `categoryOf(...)` reimplemented on top of it.
- `manipulation-filter/.../ProduceShortCircuit.java` — `!…categoryOf(failure).equals(TEMPORARY_CATEGORY)` → `!(failureCause instanceof TemporaryTransformException)`; consider naming the constant removal cleanly; javadoc prose updated.
- `manipulation-filter/.../ManipulationMetrics.java` — `@param category the failure category; {@code permanent} or {@code temporary}` (label name `category` stays).
- `manipulation-filter/.../RecordFold.java` — `failureFor(...)` wraps unexpected exceptions as `new PermanentTransformException("step '" + step.plugin() + "' failed: " + cause, cause)`; any `Category` references (~207, ~274-276) become instanceof or drop.
- `manipulation-filter/.../OnError`-adjacent code — `manipulation-plugins/.../OnError.java`: `on: permanent` absorbs `instanceof PermanentTransformException` (was `Category.PERMANENT` ~91); javadoc "Dependency failures" → "Temporary failures (a registry, a key service, …)". `OnErrorTest.java` — helper `dependency()` → `temporary()` etc. (~193-197, 223, 276, 285; import ~31).
- `manipulation-filter/.../ApplyTo.java` — `Category.PERMANENT` usages (~318-321) become `new PermanentTransformException(...)`; (`onAbsentMember` rename is Commit 2, not this one).
- `manipulation-filter/.../ApplyToTest.java`, `BudgetThrottleTest.java`, `StageInputImplTest.java`, `InjectHeaderTest.java` — update `TransformException.permanent(...)` → case-class construction and any category assertions.
- `manipulation-filter/.../RecordFoldTest.java`, `RecordManipulationFilterErrorTest.java` — all `Category.DEPENDENCY` → `TemporaryTransformException`-based assertions; metric-label assertions `"dependency"` → `"temporary"`; test-method names.
- `manipulation-test-plugins/.../ScriptedFailurePlugin.java` — `"dependency"` → `"temporary"` config value (~65-86); javadoc `@param category`; the `dependency` boolean → `temporary`; javadoc `TransformException` references; `TestPluginsTest.java` follows (~24, 82-93).
- `manipulation-it/.../FailClosedIT.java` — fixture `"category", "dependency"` → `"temporary"` (~115); test name → `...Temporary...` (~108).
- Docs (living): `docs/proxy-user-reference.adoc` — same bullets as the rename would have touched (~260, ~380/398, ~403-404, ~546) but note the type, not the enum; `docs/plugin-developer-guide.adoc` — **rewrite the "Errors and failure semantics" section** to teach the hierarchy: subclass a case for structure (e.g. `RegistryUnavailableException extends TemporaryTransformException`), `PermanentTransformException` for record-fault failures, `TemporaryTransformException` for dependency-fault; what the filter maps today; that the retry/backoff policy is the filter's to change (issue H), not the plugin's; `docs/spi-compatibility.adoc` — new bullet: the `TransformException` hierarchy is sealed; the root's permitted set (the two cases) is fixed for the SPI major; subclassing a case is additive (MINOR); adding a third case is MAJOR-only. `2026-12-record-manipulation-filter.md` — update category mentions to the hierarchy (~206, 423, 504-505, 515, 600, 985). Any remaining `git grep -i 'dependen'` hits meaning the failure category get updated; prose uses stay.
- Metric label value change: `manipulation.errors{category="dependency"}` → `"temporary"`. Call it out in #12's release notes.

### Commit 2 — `refactor(filter)!: rename ApplyTo config key absent → onAbsentMember`

- `manipulation-filter/.../ApplyToConfig.java` — record component `@Nullable Absent absent` → `@Nullable Absent onAbsentMember` (Jackson binds the component name; keep no explicit `@JsonProperty` unless one exists); `@param absent` → `@param onAbsentMember`; the `Absent` enum javadoc/`{@code absent: ...}` spellings → `onAbsentMember: ...`; unknown-key strictness now rejects `absent:` (intended).
- `manipulation-filter/.../ApplyTo.java` — javadoc config block and prose (`absent: skip|fail|clear` → `onAbsentMember: ...`), `config.absent()` → `config.onAbsentMember()`, locals/fields/`absentOutcome` naming updated for clarity (Java enum `Absent` stays), error-message strings.
- Tests: `ApplyToTest.java` (absence-policy section ~267-345; unknown-policy binding assertion ~284-286), `RecordManipulationConfigBindingTest.java` (~300-340), `RecordManipulationTest.java`, `PluginDiscoveryTest.java`, any other `absent:` config spellings in test resources/YAML.
- Docs: `docs/proxy-user-reference.adoc` (the ApplyTo section: example ~276, the absent-policy bullet ~284-288, startup validation ~571, complete example ~600-604, header-bullet listing ~569-571, metrics/`422`-adjacent references if any), `docs/plugin-developer-guide.adoc` (ApplyTo nesting example ~314-330 if it spells `absent:`), `2026-12-record-manipulation-filter.md` (~304, 572-580, 630, 667), `README.md` if it does.
- `manipulation-filter` ApplyTo keeps `skip|fail|clear`; the wire spellings are unchanged.

### Commit 3 — `refactor(sdk,filter)!: unify member-target grammar — recordMember(s), recordKey/recordValue/headersWithKey`

Implements H2. Three parts: the shared grammar type, the `ApplyTo` binding onto it (with the `to` → `recordMember` key rename riding along), and docs/tests.

- **`manipulation-sdk`** (new type, first consumers in this commit): `io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget` — final class, `@JsonCreator(mode = DELEGATING)` static parse + `@JsonValue` round-trip spelling; `kind()` (enum `KEY`/`VALUE`/`HEADERS_WITH_KEY`), `headerName()` (nullable); `equals`/`hashCode`/`toString`. Two-level grammar: a generic envelope (`IDENT` or `IDENT(args?)`) parsed once plus a per-function rule table — `recordKey` (0 args), `recordValue` (0 args), `headersWithKey(<name>)` (1 arg: non-empty, exact, case-sensitive, parenthesis-free). Keywords case-insensitive; keywords and arg name compared trimmed; clear bind-time messages listing the valid forms. **The envelope never changes when functions are added** — `headersWithKeyMatching(<regex>)` later adds a rule with quote-aware args (e.g. `headersWithKeyMatching("x-.*")`), not an envelope change. New `RecordMemberTargetTest`: envelope table test, round-trips, rejection cases (empty list semantics live in the consumer; here: blank, parens-in-name, unknown keyword, zero/one-arg violations, case variants).
- **`manipulation-filter`**: add `manipulation-sdk` dependency. Delete `ApplyToConfig.Target` and its `@JsonCreator`/`@JsonValue` — `ApplyToConfig.recordMember` is `@JsonProperty(required = true) RecordMemberTarget` (record component `to` → `recordMember`; Jackson binds the component name). `ApplyTo` consumes the shared type (`ApplyToTransform(RecordMemberTarget …)`, `Kind` references switch to `RecordMemberTarget.Kind`); `header(` spellings in javadoc/messages become `headersWithKey(`. `ApplyTo` javadoc config block: `recordMember: recordValue # recordKey | recordValue | headersWithKey(<name>)`.
- **`manipulation-it`, filter/plugin tests**: `to:` → `recordMember:`, `header(<name>)` → `headersWithKey(<name>)` in all YAML/maps; `ApplyToTest` target-parse cases move to the sdk test; `RecordManipulationConfigBindingTest` asserts the renamed key binds and the old `to:` key now fails startup (unknown key) — add that assertion.
- **Docs**: `proxy-user-reference.adoc` — new shared section **Member targets** (keys `recordMember`/`recordMembers`; values; header semantics: *every* header with the name incl. null-valued; case-insensitivity; silent dedup; bind-time rejections; example `recordMember: headersWithKey(x-auth)`); ApplyTo section updated (`recordMember:` spelling, `Via` example, error text references, startup-validation bullet); plugin-developer-guide gains a short member-target subsection for plugin developers; `2026-12-record-manipulation-filter.md` (~304, 572-580, 630, 667); `README.md` if it shows `to:`.
- **Release notes (#12)**: `to:` → `recordMember:` (ApplyTo), `header(<name>)` → `headersWithKey(<name>)`, keyword case-insensitivity, `manipulation-sdk` gains the shared grammar.

### Verify & land

- `mvn -q verify` on `main` after all three commits (ITs run in-VM — no container runtime needed; see §6).
- Land per D5; then `git push` (user, outside sandbox).
- Phase 2 must not start until these commits are on `main`.

---

## 3. Phase 2 — PR #13 after rebase

Worktree: reuse `/tmp/pr13` (or the user's preferred checkout). `git rebase main`; expect conflicts in `docs/proxy-user-reference.adoc` (both branches touch it — resolve by keeping Phase 1's renames and re-applying the PR's edits) and possibly `pom.xml`/`manipulation-it/pom.xml` (PR-only module — no conflict expected). No logic changes in the rebase commit itself. Then the substantive work, as granular commits (each green on its own where feasible):

| # | Commit (suggested) | Work | Priority |
|---|--------------------|------|----------|
| 2.1 | `refactor(schema-registry)!: plugin config keys — Duration spellings, onAbsentMember, recordMembers` | Rename `requestTimeoutMs` → **`requestTimeout`** (`Duration`, compact spelling like every other duration — `2s`; default `2s`; sub-millisecond rejected) and `negativeCacheTtlMs` → **`negativeCacheTtl`** (`Duration`; default `30s`; `0s` disables) in `SchemaRegistryClientFactory.Config` + `SchemaRegistryClient` (longs → `Duration`); validation (`requestTimeout` positive, `negativeCacheTtl` ≥ 0, `maxCacheEntries` ≥ 1) with `PluginConfigurationException`; rename plugin-side `absent` → `onAbsentMember`; **`members` → `recordMembers` (H2)** — the config component becomes `recordMembers: List<RecordMemberTarget>` (default `[recordValue]`) bound to the shared `manipulation-sdk` type; delete the hand-rolled `Member` enum/`parseMembers` switch in `SchemaRegistryEnforce`; `parseMembers` semantics (subset of key/value) preserved on the typed values but the grammar already admits `headersWithKey` — the plugin rejects `HEADERS_WITH_KEY` at configure time with "not yet supported by this plugin" (keeps the door open for issue D without shipping header semantics silently). Update javadoc config blocks, demo docs, `docs/proxy-user-reference.adoc` (service example, step example, failure/metrics bullets), and **all** plugin tests. Compact durations confirmed as project convention (`Then.shiftTimestampBy`, `5m`); `RecordMemberTarget` confirmed as the shared grammar (Commit 3 lands first). | P0 |
| 2.2 | `fix(schema-registry): registry content failures are permanent; transport failures stay temporary` | Split failure classification per T11 (merges R7), now via the H1 hierarchy: **content** — 2xx body not JSON, missing/non-textual `schema` member, unparseable Avro, uncompilable JSON (incl. unrecognised `$schema` IRI), non-404 4xx (D3) → throw a plugin-internal `RegistryContentException extends PermanentTransformException`; **transport** — connect/timeout/I/O/5xx → `RegistryUnavailableException extends TemporaryTransformException` (transport); 404 stays `SchemaNotFoundException extends PermanentTransformException`. Because the plugin-internal exceptions now *are* API-case subclasses, the enum mapping table disappears: `check(...)` lets the subclasses propagate (or rethrows the same case subclass with member context) — `SchemaNotFoundException` → permanent, `RegistryContentException` → permanent, `RegistryUnavailableException` (transport) → temporary. `RegistryUnavailableException` javadoc loses/qualifies "retrying later may succeed". Poison-cache content failures if D1 approved (same knob, same LRU bound, explicit `CacheEntry` kind, doc'd). Update `check(...)` catch sites and the proxy-user-reference failure bullets. Pin every arm with tests (2.7). | P0 |
| 2.3 | `fix(format-confluent): default JSON dialect to 2020-12; reject trailing garbage; honest javadoc` | (R1) `SchemaEntry.json(...)`: `SpecVersionDetector.detectOptionalVersion(node, false).orElse(SpecVersion.VersionFlag.V202012)` — a schema without `$schema` is legal and currently fails *every* record forever (verified against networknt 1.5.9). (R2) JSON: parse with `FAIL_ON_TRAILING_TOKENS` (dedicated mapper or `MAPPER.reader().with(...)`); Avro: assert the decoder consumed the whole payload (e.g. decode over a `ByteArrayInputStream`-backed `BinaryDecoder`, then `input.available() == 0`), else permanent "does not conform… trailing bytes" — `{"a":1}garbage` and valid-payload+garbage both currently pass. (R4 ≡ T13) Javadoc: replace the false "decoded, not materialized / decoding discards values" sentence with the truth (one decode pass; `GenericDatumReader` materialises a `GenericRecord` graph that is discarded; reader not thread-safe, hence not cached — D6). (R1/R2 tests are 2.7.) | P0 |
| 2.4 | `fix(format-confluent): do not resolve remote $refs when compiling JSON schemas` | Per D2: `JsonSchemaFactory` built with a disallow-remote loader (or equivalent). No outbound request from registry-served content; refuses the SSRF/no-timeout hole on the record path. Pin with test (2.7). Docs (2.6). If D2 rejected at review time, the docs note + test are still mandatory; only the mechanism differs. | P0 |
| 2.5 | `perf(format-confluent): fetch schemas on an internal executor; coalesce concurrent fetches` | Per D4/R6: move fetch+compile off the assembly thread onto an internal executor; per-id `CompletableFuture<SchemaEntry>` in the cache (completed futures live in the LRU map like entries today; negative/poison entries as today); concurrent records referencing one uncached id trigger exactly one HTTP fetch and one compile (today: N fetches + N compiles). Failures complete the future exceptionally and evict it (subject to negative/poison caching). The step's `transform` returns a stage completed by the fetch — never blocks the assembly thread (plugin-developer-guide contract). Fallback if rejected: `synchronized` double-check stopgap, documented as such. Concurrency smoke test in 2.7. | P0/P1 (D4) |
| 2.6 | `docs(schema-registry): …` (caching clarity; Apicurio ccompat; header-framing limitation; auth note; README; base-path) | (T4/R8c) Caching bullet rewrite: validators are compiled at fetch time; one cached `SchemaEntry` per id bundles Avro `Schema` **or** compiled `JsonSchema`; no TTL (ids immutable); LRU-bounded by `maxCacheEntries`; "not registered" 404s negative-cached for `negativeCacheTtl`; other non-404 errors never cached; negative entries count toward `maxCacheEntries`; poison entries (D1) likewise. (T6) Document Apicurio: point `url` at the ccompat base (e.g. `/apis/ccompat/v7`); same surface (`GET /schemas/ids/{id}`, `Accept: application/vnd.schemaregistry.v1+json`); 2xx/404 split survives; `schemaType` AVRO/JSON/PROTOBUF (absent ⇒ treated as AVRO, matching legacy Confluent); ccompat must be enabled; Basic auth only (no mTLS/OAuth yet); verify 404 pass-through and `schemaType` handling against MockRegistry-based ITs before claiming full support (2.7). Also `SchemaRegistryClientFactory` javadoc: "Confluent ccompat-compatible registries, including Apicurio". (T12) Header-framing limitation, explicit: Confluent's header-carried schema-id framing is not supported; such records fail with "not in Confluent wire format" — use magic-byte framing; see issue D. (R8f) `basicAuthUserInfo`: plaintext in the proxy config; no secret-resolution surface exists yet; protect the file; Kroxylicious will gain one eventually. (R8e) Keep "Enforcement is by schema id only" as written (steps cannot see the topic — `StageInput`/`BatchView` carry none). (R8b docs) base-path prefix case (`url: …/apis/ccompat/v7`) — the trimming logic supports it; document + test it. (T2/4907386449) Demo README: client hand-frames values … "This is necessary to demonstrate the case where the records are not schema-valid." — apply verbatim. (T3) `requestTimeout: 2s` / `negativeCacheTtl: 30s` spellings in every example (service example, step example, docs demo snippets). Fail-closed wording for unsupported types kept; note future `onUnsupported` knob is a pure addition. (R9/tests docs) none. | P0 |
| 2.7 | `test(schema-registry): …` | The full gap list (both reviews, priority order merged): **(1)** `SchemaRegistryClientFactoryTest` (new) — bad scheme, missing host, query/fragment/userinfo rejected, blank `basicAuthUserInfo`, `requestTimeout ≤ 0`, `negativeCacheTtl < 0`, `maxCacheEntries < 1`, defaults applied, base-path URL preserved (R_factory, review1 testing #1 — the biggest gap). **(2)** `$schema`-absent case + a table test over the five supported dialect IRIs + unrecognised `$schema` IRI (pin chosen behaviour) (#2/#8). **(3)** Trailing-garbage rejection: Avro payload + junk; JSON `{"a":1}garbage`; concatenated documents (#3). **(4)** Connection refused (not just HTTP 500) and request-timeout path → `RegistryUnavailableException` → temporary (MockRegistry: closed-port or delayed response) (#4). **(5)** Remote-`$ref` test: registry-served schema with a remote ref triggers **zero** outbound requests (pins D2); if docs claim instead that refs are allowed, pin the opposite — either way, never silent (#5). **(6)** IT gaps — mixed conforming/non-conforming batch asserting `recordErrors` indices; `recordMembers: [recordKey]` end-to-end; tombstone + `onAbsentMember: fail` end-to-end rejection; reject-vs-respond for a header-framed record (documents T12 limitation) (#6). **(7)** Client details: `negativeCacheTtl: 0` disables caching of 404s; TTL expiry refetches; base-path URL; concurrency smoke — N threads, same uncached id, exactly one fetch and one compile (#7; matters once coalesced). **(8)** Content-vs-transport arms (2.2's mapping table): 500 → temporary, refused → temporary, timeout → temporary, body-not-JSON → permanent, unparseable Avro → permanent, uncompilable JSON → permanent, poison-cache behaviour (D1) (T11). **(9)** Poison entries count toward `maxCacheEntries`; eviction still LRU (R8c). **(10)** `SchemaRegistryEnforceIT` renames `dependency` → `temporary` per Phase 1 (comes free with the rebase). Keep `ServiceRegistrationTest` and the in-process `MockRegistry` approach — do not introduce Docker (#8). | P0 |
| 2.8 | (rides along, not a separate commit) | Client hardening folded into 2.1/2.5: connect timeout — derive from the configured request timeout or set it explicitly (default asymmetry 5s-connect vs 2s-request rejected); `url` rejects query/fragment/userinfo (`…?x=y` silently broke paths; userinfo threw an opaque error); document/test base-path prefix (R8a, R8b). `SchemaRegistryClient.close()` stays a documented no-op (correct — keep the javadoc, R8d). | P1 |

**P0 before merge:** 2.1, 2.2, 2.3, 2.4, 2.5, 2.6, 2.7. **P1:** 2.8 leftovers, Apicurio verification, IT depth. There is no 2.9; deferrals go to Phase 3, not this PR.

**Review1 bottom-line check:** the four must-fix items are all present — `$schema` default (2.3), trailing-garbage strictness (2.3), blocking/coalesced fetch off the assembly thread (2.5), a conscious member-naming call (§1.1 H2/T8, recorded in §1.3). Review2's proposed end-state items are all mapped (§5).

---

## 4. Phase 3 — issues to file (deferred; do not do here)

File after Phase 2 work starts (or alongside), referencing #13. A is now filed as **#14**; numbering for the rest is assigned at filing time.

- **A. Cross-step parse reuse for record-scope and payload-scope plugins** (Tom's review body, T1) — **filed as #14** (`enhancement`, `deferred`). Motivating case: PR #13 decodes/validates and discards; any later low-level plugin re-parses. Sketch: engine/SPI-level per-record **codec memo**, valid only for the record's processing lifetime (never-retain, never-share-across-threads), consulted by `PayloadContext.read` / `Payload.as`, plus framing-aware Confluent codecs (`confluent-avro`/`confluent-json`, `schemaKey` = registry id) for payload-scope plugins. Explicitly **not** expressible today: payload-scope steps nest under `ApplyTo`; the tree dies with it; `StageInput`/`RecordEdit` have no channel; re-expressing this plugin as payload-scope loses the permanent/temporary categorisation (`ApplyTo` wraps nested failure as `permanent`). Cite the zero-marshalling rule as the in-chain precedent. Big-ticket SPI; pre-freeze is the right time to *design* it, not slip it in.
- **B. Config naming norms for the manipulation surface** (T7, T8 — member-target axis now settled by H2; issue re-scoped). One written norm, debated once, applied everywhere: what H2 decided is recorded as the member-target chapter (`recordMember`/`recordMembers`, value grammar, two-level parser); the remaining axes are: absent-policy key shapes beyond `onAbsentMember` (`onNonConform*`/`onUnsupported*` for future policy knobs, including the structured per-member `recordMembers: [{recordValue: …}]` shape question review1 raised), `onNonConform` vs verb-free vs action-naming preference for policy keys, duration spellings (`requestTimeout` vs `*Ms` — H2/2.1 adopts compact durations as the datapoint), enum casing/spellings, `required` conventions, one naming strategy per axis, when `clear` is a legitimate absent-policy (headers vs key/value), and the `validateMembers`-vs-verb-free review for future action-ish keys. No longer owns member-target keys. Feeds #12.
- **C. Subject/topic enforcement for SchemaRegistryEnforce** (T5/4907409997). One issue, both routes documented: (1) configured subject (`subject: orders-value`) — `GET /schemas/ids/{id}/versions` (verify on Confluent *and* Apicurio ccompat before committing), cacheable per id, no SPI change, tight coupling to Proxy User bookkeeping; **leaning (1)** as an optional knob on this plugin. (2) automatic `{topic}-key`/`{topic}-value` — needs an additive SPI change (topic on `StageInput` or `BatchView`); compatible with the add-only policy; bigger. Decide after the Apicurio endpoint is verified.
- **D. Confluent header-framed wire format support** (T12/4906690019, robobario). Header-carried schema id as an alternative to the magic-byte envelope: decide header name(s), accept-both vs framed-only, semantics of `recordMembers: [headersWithKey(<name>)]` when the id lives in a header (the H2 grammar already admits the target; the plugin rejects it today). Until then, header-framed records produce "not in Confluent wire format" — the proxy-user-reference limitation line (2.6) covers this.
- **E. Format-specific validator configuration** (T10/4907469236, Tom). networknt treats `format` as annotation by default; an opt-in (e.g. `validateFormats: true` inside a `jsonSchema:` block) is the obvious shape; Avro logical types could grow similarly. Docs already position unsupported-type handling as fail-closed hard fail, so nothing constrains this knob.
- **F. Service/plugin metrics for SchemaRegistryEnforce** (R8g). Cache hits/misses/size, fetch failures by outcome, negative-cache hits, poison hits (if D1 lands); engine's `errorsCounter{category}` is the only metric today. Fine to defer past the freezing release.
- **G. Remote `$ref` support (allow-list) for JSON schemas** (R3, if D2's disallow stands). Explicit allow-list of resolvable `$ref` hosts, loader configuration, timeout bound, and categorisation of remote-fetch failure (content/permanent vs transport/temporary); or formally declare remote refs unsupported forever and close.
- **H. Filter-level retry/backoff for temporary failures** (this session's H1 motivation — "delay sending the response"). The engine owns retry, not the plugin: today a temporary failure under `respond` returns `UNKNOWN_SERVER_ERROR` immediately; a future change could delay the produce response and re-attempt the manipulation (or at least the registry fetch) with backoff, raising throughput/latency behaviour when the registry wobbles. Design questions to settle: is retry inside the filter safe at all (broker never saw the forwarded request, so *not forwarding* makes broker-side duplicates impossible — but re-running steps requires steps to be idempotent/pure; plugins must declare or be restricted), interaction with the inflight budget and batch ordering under retry, who configures it (`onError: { policy: respond, retry: {...} }`?), whether only the registry fetch is retried (cacheable, idempotent) or the whole pipeline, and metrics/visibility. Enabled by — but not delivered by — the H1 hierarchy. Big-ticket engine work; do not start before the hierarchy lands and PR #13 merges.

---

## 5. Phase 4 — PR replies (after scope confirmed)

Short per-comment dispositions via `gh api repos/tombentley/kroxy-record-manipulation/pulls/13/comments/{id}/replies` (not a formal re-review). Draft text, filled with commit refs once known:

| Review/comment | Disposition |
|---|---|
| Review body — low-level parse cost | Deferred: #14 (codec memo). javadoc corrected (2.3); this plugin cannot re-express as payload-scope without losing categorisation (ApplyTo wraps nested failure as permanent). |
| 4907386449 (demo README) | Accepted verbatim — 2.6. |
| 4907398051 (durations) | Done — Duration spellings (2.1); Convention confirmed from `Then.shiftTimestampBy`; datapoint for issue B. |
| 4907404876 (caching) | Docs rewritten — one cached `SchemaEntry` per id holds schema+compiled validator; 404s negative-cached; other errors never cached (2.6). |
| 4907409997 (subjects) | Leaning (1) configured-subject knob, behind optional key, not this PR; (2) needs SPI topic exposure; both in issue C. Verify Apicurio ccompat `/schemas/ids/{id}/versions` first. |
| 4907419269 (Apicurio ccompat) | Yes with config; documented (2.6); ITs verify 404 + `schemaType` before we claim support (2.7). |
| 4907428494 (`members`) | Superseded by H2: `members:` → `recordMembers:` in the plugin and `to:` → `recordMember:` in `ApplyTo`, shared grammar in `manipulation-sdk`; the member-target axis of the naming norm is now settled (Phase 1 Commit 3 + Phase 2.1). |
| (no comment) `to:` rename | No review comment covers this; it is part of H2 for consistency — announced in #12's release notes like the other renames. |
| 4907440286 (`onAbsentMember`) | Renamed everywhere — plugin, ApplyTo, docs, tests (1.2/2.1). Norms ask is issue B. |
| 4907453828 (`dependency`) | Landed as the sealed hierarchy — `PermanentTransformException`/`TemporaryTransformException`; `Category` dropped (Phase 1, H1). |
| 4907469236 (format-specific config) | Agreed; deferred — issue E. |
| 4907490023 (broken-schema categorisation) | Fixed — content failures are permanent (INVALID_RECORD); transport failures stay temporary (UNKNOWN_SERVER_ERROR) (2.2); poison cache: D1. |
| 4906690019 (header framing, robobario) | Not this PR — issue D; limitation documented (2.6). |
| review1 items R1–R9 | All mapped: 2.2–2.8 + §1.1 + issues B/E/F/G. See §7. |

---

## 6. Phase 5 — verification and landing

- **Phase 1:** `mvn -q verify` on `main` after all three commits. **ITs need no container runtime** — `manipulation-it` runs a real Kroxylicious proxy against an **in-VM** Kafka (`io.kroxylicious.testing` junit5 extension, in-VM `kafka_2.13` in test scope); they run as part of `verify` unless `-DskipITs`. A green run is expected; do not skip them.
- **Phase 2:** `mvn -q verify` on the rebased branch; the PR's 36 tests stay green per commit; new tests (2.7) land with their fixing commits.
- **Demo** (`demo/schema-registry-enforce/run-demo.sh`) needs **podman** (KRaft broker + `cp-schema-registry`) — not available in this sandbox; leave the demo run to the user or CI. Demo docs must still match the renames (2.6).
- **Docs** render as AsciiDoc; eyeball the changed sections.
- After the PR's CI run: confirm `FailClosedIT` green with the `"temporary"` fixture; sweep living files with `git grep -i dependency` for stray category mentions.
- **Landing:** user pushes `main` (Phase 1) and the PR branch (Phase 2); force-push only with confirmation. #12 release notes pick up the breaking-change lines (see §9).

---

## 7. Traceability (sources → dispositions)

| Item | Source | Disposition |
|---|---|---|
| R1 `$schema`-absent → spurious retriable `UNKNOWN_SERVER_ERROR`; documented 2020-12 default doesn't exist | review1 bug 1; review2 "defaulting to 2020-12" docs line | 2.3 (+ tests 2.7-2) |
| R2 trailing garbage passes (Avro & JSON) | review1 bug 2 | 2.3 (+ tests 2.7-3) |
| R3 remote `$ref` fetched at compile time, no timeout/allow-list | review1 bug 3 | D2 → 2.4 (+ test 2.7-5); issue G if allow-list wanted |
| R4 javadoc misstates decode; per-record `GenericDatumReader`; allocation | review1 bug 4 | ⊇ T13 → 2.3 (+ D6) |
| R5 `members`/`absent` shape is the hard-to-change-later decision | review1 "evolution shape"; T7; T8 | **Answered, not open:** §1.1 (H2 — member-target grammar settled, flat shape kept; `onAbsentMember` per T8); structured shape → issue B. §1.3 records the conscious accept. |
| R6 blocking HTTP + compile on assembly thread; no in-flight coalescing; hurts when registry sick | review1 "Design / evolution shape" | D4 → 2.5 (+ concurrency test 2.7-7) |
| R7 registry-held broken content → wrongly `dependency`/retriable | review1 "Failure categorisation…"; T11/4907490023 | **Merged once** → 2.2 (+ D1, D3) |
| R8a connect timeout 5s ≷ request timeout 2s | review1 small items | 2.8 (derive from configured timeout; document) |
| R8b `url` accepts query/fragment/userinfo; base-path undocumented/untested | review1 small items | 2.8 + 2.6 docs + 2.7-1/7 tests |
| R8c negative entries count toward `maxCacheEntries` | review1 small items | documented in 2.6; test 2.7-9 |
| R8d `SchemaRegistryClient.close()` no-op | review1 small items | keep as-is; javadoc stays (no action) |
| R8e no subject/topic awareness; id-only enforcement | review1 small items; T5 | keep + docs 2.6; future → issue C |
| R8f plaintext `basicAuthUserInfo`; no secret-resolution surface | review1 small items | docs note 2.6; no code change |
| R8g no per-plugin metrics | review1 small items | deferred → issue F |
| R9.1–R9.8 test gaps | review1 "Testing" | 2.7 (items 1–10); IT content kept in-process, no Docker |
| T1 Tom top-level: parse cost across steps | review2 review body | **#14** (filed 2026-12-14); PR carries javadoc fix only (2.3). |
| T2 README rewording | review2 4907386449 | 2.6 |
| T3 Duration spellings | review2 4907398051 | 2.1; issue B datapoint |
| T4 caching docs clarity | review2 4907404876 | 2.6 |
| T5 subject enforcement | review2 4907409997 | issue C (lean: configured subject) |
| T6 Apicurio ccompat | review2 4907419269 | 2.6 docs + factory javadoc; 2.7 verification |
| T7 `members` naming | review2 4907428494; R5 | **Superseded by H2** (this session): `members:` → `recordMembers:` (`recordKey`/`recordValue` values, shared `manipulation-sdk` grammar); not deferred to issue B. |
| H2 unified member-target grammar | this session (Tom's proposal) | Phase 1 Commit 3 + Phase 2.1; issue B re-scoped; issue D anticipates headersWithKey. |
| T8 `onAbsentMember` rename + norms ask | review2 4907440286; R5 | committed rename (Phase 1/2.1); deeper ask → issue B |
| T9 `dependency` → `temporary` | review2 4907453828 | **Superseded by H1** (this session): lands via the sealed hierarchy (permanent/temporary); metric label becomes `temporary` either way. |
| H1 sealed `TransformException` hierarchy | this session's design review of the T9 decision (Tom's proposal) | Accepted for Phase 1 Commit 1 — see §1.1 H1 row and §2. |
| H1-followup — filter-level retry/backoff | Tom's H1 motivation ("delay sending the response") | Issue H (Phase 3); not this plan's work. |
| T10 format-specific validators | review2 4907469236 | issue E |
| T11 broken-content categorisation | review2 4907490023; R7 | merged with R7 → 2.2 (+ D1, D3) |
| T12 header-framed support + docs limitation | review2 4906690019 | issue D; limitation docs 2.6 |
| T13 javadoc decode-cost sentence (falls out of triage) | review2 "verified-accurate javadoc fix"; R4 | 2.3 |
| Amalgamation note | both | duplicates merged: R7≡T11, R4⊃T13, R5≡T7+T8; review2 item ids kept for traceability. |

---

## 8. Definition of done

- Phase 1 merged on `main`; `mvn -q verify` green.
- `schema-registry-enforcer` rebased; per-commit green; **36 + new tests green**; `-DskipTests=false` obviously.
- proxy-user-reference reads consistently with code (durations, `onAbsentMember`, `recordMember(s)`/`headersWithKey`, failure categories, caching, Apicurio, header-framing limitation).
- PR #13 updated; replies posted (#13 comments table above); release-note lines for #12 (metric label, config keys incl. `to:`/`absent`/`members:`, SPI hierarchy + `Category` removal, `ScriptedFailurePlugin` `category: temporary`).
- Phase 3 issues filed and cross-linked; #12 updated.
- Nothing pushed without the user (sandbox); no force-push of shared branches without confirmation.

## 9. Risks and notes

- **Metric label break** (`dependency` → `temporary`), **config key breaks** (`*Ms` durations, `absent` → `onAbsentMember`, `to:` → `recordMember:`, `header(<name>)` → `headersWithKey(<name>)`, `members:` → `recordMembers:`) and the **SPI break** (`TransformException` hierarchy: `Category`/`category()`/factories removed; sealed root fixed with exactly two permitted cases) — all pre-freeze, all noted for #12. Once the freezing release publishes, the permitted set and the two cases' signatures are frozen for the major (`spi-compatibility.adoc`).
- **Poison caching (D1)** is the only behaviour change with operational surprise potential; it is fail-closed, bounded by `maxCacheEntries`, and documented (2.6).
- **D2 disallow** changes outcomes for schemas that use remote `$ref` and currently compile — they become `INVALID_RECORD`. Call out in #12 release notes; allow-list path is issue G.
- **Rebase conflicts** expected in `docs/proxy-user-reference.adoc`; resolve preserving Phase 1 renames; keep rebase commit conflict-only.
- **ITs** run against an in-VM Kafka (`io.kroxylicious.testing`); no container runtime is needed, so `mvn -q verify` covers them. The demo (needs podman) cannot be run in this sandbox — verify via CI or by hand.
- **`ScriptedFailurePlugin`** is a test plugin but ships in the jar; its `category` spelling change is part of the same breaking-change set — implementations (this repo's ITs) all updated.
- **`2026-12-record-manipulation-filter.md`** is edited for category mentions only; its content is not rewritten here.
- The untracked `review1.md`/`review2.md` stay untouched as the audit record; `2026-12-schema-registry-enforcer.md` itself can be committed or kept local at the user's discretion.
