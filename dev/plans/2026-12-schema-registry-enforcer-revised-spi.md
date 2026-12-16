# Plan — PR #13 (Schema registry enforcer) on the revised SPI

**Namespaces after the 2026-12-15 restructure (supersedes references below):** the contracts were nested — `spi.record`, `spi.payload`, `spi.error`; `HeaderView` lives in `manipulation.records` (unified header type); the engine's `RecordTransform` is now `RecordEditor`. Where this plan names an old path or type, read it against that layout.

**Status:** proposed; nothing implemented. Supersedes `2026-12-schema-registry-enforcer.md` §3 (Phase 2) and §5 (Phase 4 replies). Valid **only after** `2026-12-spi-redesign.md` phases S1–S7 are landed on `main` — the phases there are its direct dependencies. `2026-12-post-merge-mop-up.md` carries everything deliberately *not* done here.

**Governing constraint:** the freezing release has not been designated (S-phases land pre-freeze); this plan makes zero further SPI/library changes beyond what `2026-12-spi-redesign.md` authorises. The framing module (`manipulation-framing-confluent`) is unfrozen; everything in it may still be reshuffled while this PR is open.

**PR state (verified 2026-12-14):** #13 open; `schema-registry-enforcer` at `6f5edd5` (detached in `/tmp/pr13` and `/tmp/shared/kroxy-pr13`); base `main` now at `b9310df` **after S-phases land** (at writing: still `b9310df` — this plan assumes the rebased world). 36 tests green at `6f5edd5` per review1.

**Commit style:** Conventional Commits with a scope — `<type>(<scope>)[!]: summary` (as `2026-12-spi-redesign.md`); scopes here are `schema-registry` (the PR module) and `framing-confluent` (the framing module).

**Execution order:** V1 rebase (mechanical) → V2 registry client/SchemaEntry move into the framing module + config renames → V3 failure split → V4 JSON strictness (in shared helpers) → V5 remote `$ref` → V6 async fetch → V7 docs → V8 tests → V9 PR replies. Phases 2.1–2.8 of 2026-12-schema-registry-enforcer.md map 1:1 onto these with two scope changes called out in §1.

**SchemaEntry opens (S7 follow-up, see `2026-12-spi-redesign.md` — landed 2026-12-15):** the entry is now the open container `{ schemaId, rawSchemaType (verbatim), @Nullable compiled }` with `compiledAs(Class<T>)` (wrong/absent ⇒ `RegistryContentException`) and `isCompiled()`; the client resolves a `SchemaCompiler` for the raw type **at fetch time** — compile-once/cache-forever unchanged; AVRO/JSON ship as built-in compilers (`AvroSchemaCompiler`/`JsonSchemaCompiler`) inside the framing module; unknown types carry `compiled == null` and the enforcer fails permanent naming the raw type — behaviour identical to the old `UNSUPPORTED` arm. Wherever this plan says "SchemaEntry"/"the shared JSON-compile path", read it as the open entry and the built-in compilers.

---

## 1. Decisions

### 1.1 Decisions taken (binding) — PR rescope under the revised SPI

| # | Decision |
|---|----------|
| **V-D1** | **The enforcer stays a record-scope plugin for this PR.** The SPI blocker is gone — after S2a/S4, recasting as a payload plugin no longer loses the permanent/temporary categorisation. But the recast is *not* done here: (a) root placement keeps a single step for `Members: [recordKey, recordValue]` with one shared registry client and cache — as a payload plugin, key and value need two `ApplyTo` blocks and two configuration copies; (b) for pipelines with **no downstream payload plugins** (validation-only deployments), a recast is strictly worse: it forces an extra re-encode on the happy path for zero reuse benefit (parse-for-encode trade); (c) the PR is P0-scoped (36 tests, docs, demo, ITs) and a scope recast multiplies its surface and its review cycle; (d) the mechanism that actually monetises the recast — `Chain` + codec-aligned links (S6/S7) — only pays in composed pipelines, which deserve measured evidence, not faith (see `2026-12-post-merge-mop-up.md`: recast + benchmark is the natural next PR). **The former objection in review ("ApplyTo wraps nested failure as permanent") is recorded as resolved-by-S4** — the recast is legal; it is just not *this* PR.` |
| **V-D2** | **Hand-rolled framing/registry code is deleted from the PR; the plugin consumes `manipulation-framing-confluent`.** `ConfluentWireFormat` deleted (superseded by `ConfluentFraming`); local `SchemaEntry` and plugin-internal exceptions deleted (superseded by framing module's `SchemaEntry` incl. 2020-12 dialect default, trailing-garbage assertion, disallow-remote-`$ref` factory); failure split (2.2) implemented on the **shared** exception types (`RegistryContentException` / `RegistryUnavailableException` / `SchemaNotFoundException` / `SchemaResolvingException`) so client, codecs and enforcer categorise identically. |
| **V-D3** | Everything in 2026-12-schema-registry-enforcer.md §1.2 is **carried unchanged**: D1 (poison cache, `negativeCacheTtl` knob, LRU bound, explicit `CacheEntry` kind), D2 (disallow remote `$ref` — docs *must* state the behaviour either way), D3 (non-404 4xx ⇒ permanent), D4 (async coalesced fetch — P0; `synchronized` fallback only as documented stopgap), D6 (no `GenericDatumReader` cache — not thread-safe), compact durations (`requestTimeout: 2s`, `negativeCacheTtl: 30s`), `recordMembers` list with default `[recordValue]`. |
| **V-D4** | **Header-framed values remain unsupported in this PR** (fail closed: "not in Confluent wire format"). The H2 grammar already admits `headersWithKey(...)` as an enforcer target; the plugin still rejects `HEADERS_WITH_KEY` at configure time with "not yet supported" — now with the honest reason: header-carried ids need the record context (X1) — it landed with S5; the framing classes land with issue D. Docs carry the pointer, not just the apology. |
| **V-D5** | No new SPI changes in this PR, full stop. Any change request surfacing here that would touch `manipulation-spi` bounces back to `2026-12-spi-redesign.md` (or is rescoped as an additive MINOR follow-up post-merge, 2026-12-post-merge-mop-up.md). |
| **V-D6** | Metrics stay as-is: `ManipulationMetrics.errorsCounter{category=permanent\|temporary}` is the only metric; per-plugin service metrics (cache hits/misses/poison hits) are issue F, post-merge. |

### 1.2 Open calls

| # | Question (source) | Recommendation |
|---|-------------------|----------------|
| V-D6 | Should the registry client + cache move into `manipulation-framing-confluent` (V2) or stay in `manipulation-schema-registry`? | **Move it** (per F1: layering requires it — codecs resolve through `SchemaResolver`, the enforcer shares the client/cache; two caches would double memory and skew poison-cache semantics). The plugin module keeps only the plugin (`SchemaRegistryEnforce`), service registration, ITs, demo. |

---

## 2. Phases (each green per commit where feasible)

### V1 — `chore(schema-registry): rebase onto post-SPI-redesign main`

`git rebase main` — expect conflicts in: `pom.xml`/`manipulation-it/pom.xml` (module list), `manipulation-schema-registry/pom.xml` (framing module dependency — trivial), `docs/proxy-user-reference.adoc` (module list + renamed pages), `docs/spi-compatibility.adoc` (module→package bullets), any stale `manipulation-payload-spi` references. Resolution rule: keep `main`'s rewritten text re-applied with the PR's content edits; commit must contain *only* conflict resolution. `mvn -q verify` green before anything else.

### V2 — `refactor(schema-registry)!: consume framing module; Duration config keys; onAbsentMember; recordMembers` (was 2.1)

- Delete from the PR module: `ConfluentWireFormat`, `SchemaEntry`, `RegistryUnavailableException`, `SchemaNotFoundException` (now framing-module types); add dependency on `manipulation-framing-confluent`. The framing module's `SchemaEntry` is the **open container** (see the preamble): opaque compiled artifact, string `rawSchemaType` dispatch; the client resolves compilers at fetch time; the enforcer's `switch` becomes string dispatch over `rawSchemaType()` with the same three-way behaviour (AVRO / JSON / permanent failure naming the type).
- Registry client + cache: moved into `manipulation-framing-confluent` (`…confluent.registry`) **unchanged in behaviour**, keeping `ServiceLoader` wiring from the PR's `META-INF/services` (`SchemaRegistryClientFactory` service stays discoverable from the same artifact users configure); the plugin consumes it via `serviceClient(SchemaRegistryClient.class, …)` exactly as today. (Move = git-friendly file move commit, then no other changes in the same commit.)
- `SchemaRegistryClientFactory.Config`: `requestTimeoutMs` → **`requestTimeout`** (`Duration`, `2s`), `negativeCacheTtlMs` → **`negativeCacheTtl`** (`Duration`, `30s`, `0s` disables); `maxCacheEntries` stays; validation (`PluginConfigurationException`): positive timeout, non-negative TTL, `maxCacheEntries ≥ 1`; query/fragment/userinfo **rejected** in `url`; connect timeout derived from `requestTimeout`; base-path prefixes (`url: …/apis/ccompat/v7`) supported + documented + tested (was 2.8 ride-along — lands here now, not deferred).
- Plugin config keys: `absent` → **`onAbsentMember`**; **`members` → `recordMembers: List<RecordMemberTarget>`** (default `[recordValue]`), parsed via the shared `RecordMemberTarget` (H2); the hand-rolled `Member` enum / `parseMembers` switch is deleted; `HEADERS_WITH_KEY` rejected at configure time ("not yet supported — see issue D / SPI context gate", V-D4); `recordMembers: []` fails bind.
- Demo docs, javadoc config blocks, proxy-user-reference service + step examples — all spellings updated.

### V3 — `fix(schema-registry): registry content failures are permanent; transport failures stay temporary` (was 2.2)

Unchanged policy, now on shared types: **content** — 2xx body-not-JSON, missing/non-textual `schema` member, unparseable Avro, uncompilable JSON (incl. unrecognised `$schema`), non-404 4xx (D3) → `RegistryContentException extends PermanentTransformException`; **transport** — connect/timeout/IO/5xx → `RegistryUnavailableException extends TemporaryTransformException`; 404 → `SchemaNotFoundException` (permanent). `SchemaRegistryEnforce.check(...)` catch sites collapse to type-directed propagation. `RegistryUnavailableException` javadoc drops/qualifies "retrying later may succeed" (it carries transport semantics only). Poison-cache content failures (D1 approved): cached for `negativeCacheTtl`, count toward `maxCacheEntries`, LRU eviction unchanged, doc'd in failure bullets.

### V4 — `fix(framing-confluent): JSON dialect default 2020-12; trailing-garbage rejection` (was 2.3)

Implemented **once** in `manipulation-framing-confluent`'s built-in JSON schema compiler (open-entry design, F4) — not in this plugin only: the compiler does `SpecVersionDetector.detectOptionalVersion(node, true).orElse(SpecVersion.VersionFlag.V202012)` (a `$schema`-less schema is legal and must not fail every record; **note: `true`, not `false` as first sketched** — verified against networknt 1.5.9, the `false` flag silently degrades an *unrecognised* `$schema` to 2020-12 instead of failing, and "unrecognised `$schema`" must stay a content failure per V3); JSON parse with `FAIL_ON_TRAILING_TOKENS`; Avro payload must decode to exhaustion (`input.available() == 0`), else permanent "does not conform … trailing bytes" (Avro decode-validate stays in the validate helpers until the Avro codec absorbs it, see 2026-12-post-merge-mop-up.md). Plugin javadoc corrected (one decode pass; `GenericDatumReader` not thread-safe → constructed per call, per D6). Pin: `$schema`-absent schema passes; `{"a":1}garbage` fails; `valid+garbage` fails (was 2.7-2/3 — moved into module tests, reused here via dependency).

### V5 — `fix(framing-confluent): remote $ref is not resolved when compiling JSON schemas` (was 2.4)

Per D2: disallow-remote loader in the built-in JSON schema compiler (framing module); registry-served schemas with remote refs fail closed as **content** failures (permanent / `INVALID_RECORD`) — resolution is deferred to validation time by networknt and throws `InvalidSchemaException`, which the validate helpers report as one problem; zero outbound requests, pinned by test. Docs: proxy-user-reference states the behaviour (not "default is allow"); behaviour change in release notes (D2 documented as deliberate). Allow-list path stays issue G.

### V6 — `perf(framing-confluent): schema fetch and compile on an internal executor; coalesced` (was 2.5)

Per D4/R6, inside the client (framing module now): fetch+compile on the client's internal executor; per-id `CompletableFuture<SchemaEntry>` in the LRU map (negative/poison entries unchanged); N concurrent records on one uncached id ⇒ exactly one HTTP fetch + one compile; failures complete exceptionally and evict (subject to negative/poison caching); the step never blocks the assembly thread (plugin-developer-guide contract); `synchronized` stopgap only as documented fallback if the async version is cut. Concurrency smoke test (was 2.7-7) lands in the module's test suite.

### V7 — `docs(schema-registry): caching clarity; Apicurio ccompat; header-framing limitation; auth note; README; base-path` (was 2.6)

Caching bullet rewrite (compiled validators per id, no TTL, LRU-bounded, 404s negative-cached, non-404 errors never cached, negative+poison count toward `maxCacheEntries`); Apicurio ccompat (`url: …/apis/ccompat/v7`, `Accept` header, `schemaType` absent ⇒ treated as AVRO, 2xx/404 split survives, verify 404 + `schemaType` pass-through with MockRegistry ITs before claiming support; ids are the **contentId** by default (ccompat `globalId` mode exists for v2-era data); Basic auth only); `SchemaRegistryClientFactory` javadoc "Confluent ccompat-compatible registries, including Apicurio"; **header-framing limitation now references issue D** (X1 landed with S5) — "not in Confluent wire format" fails closed today; base-path prefix documented + tested; `basicAuthUserInfo` plaintext note; `on: permanent`/temporary behaviour for nested failures documented only in terms of this plugin's *record-scope* position (nesting semantics unchanged for this plugin; see S4 for the nested case); durations in every example; demo README reworded per T2 (client hand-frames — verbatim).

### V8 — `test(schema-registry): close the gap list` (was 2.7)

Unchanged substance; re-homed: module-level tests in `manipulation-framing-confluent` (factory validation incl. base-path URL, dialect table next to the built-in compilers, trailing garbage, remote-`$ref`, concurrency smoke — these largely *moved* with V2/V6); plugin-level tests here: content-vs-transport arms (500→temporary, refused→temporary, timeout→temporary, body-not-JSON→permanent, unparseable Avro→permanent, uncompilable JSON→permanent, poison-cache behaviour + LRU interplay), binding tests ("`to:` now fails at startup", unknown-key strictness, `recordMembers: []` rejected), IT gaps (mixed batch `recordErrors` indices, `recordMembers: [recordKey]` end-to-end, tombstone + `onAbsentMember: fail` rejection, reject-vs-respond on header-framed bytes documents the limitation), `negativeCacheTtl: 0`, TTL expiry refetch, `SchemaRegistryEnforceIT` `"temporary"` fixture per S2. Keep in-process MockRegistry; no Docker.

### V9 — PR replies (replacing 2026-12-schema-registry-enforcer.md Phase 4 dispositions)

| Review/comment | Disposition |
|---|---|
| Review body — low-level parse cost | SPI is redesigned (see `2026-12-spi-redesign.md`): exception propagation lands (S4), `Chain` composition exists (S6), framing codecs (format modules) are a published library. The categorisation-loss objection is resolved; the recast remains **deliberately not this PR** (V-D1); parse-sharing for composed pipelines is tracked as a post-merge validation (2026-12-post-merge-mop-up.md). javadoc corrected (V4). |
| 4907386449 (demo README) | Accepted verbatim — V7. |
| 4907398051 (durations) | Done — V2. |
| 4907404876 (caching) | Docs rewritten — V7 (one cached entry per id: schema + compiled validator, LRU, negative cache, poison cache). |
| 4907409997 (subjects) | Leaning (1) configured-subject knob as optional follow-up; (2) needs topic exposure — landed with S5 (`StageInput.topic()`), verify Apicurio `/schemas/ids/{id}/versions` before committing; both stay in issue C, `2026-12-post-merge-mop-up.md`. |
| 4907419269 (Apicurio ccompat) | Yes with config; documented (V7); ITs verify before support is claimed (V8). |
| 4907428494 (`members`) | `members:` → `recordMembers:` (H2), shared `RecordMemberTarget`; V2. |
| (no comment) `to:` rename | Release-note line; no reply needed beyond the table. |
| 4907440286 (`onAbsentMember`) | Renamed everywhere — V2 + S2b. |
| 4907453828 (`dependency`) | Landed as the sealed hierarchy (S2a). |
| 4907469236 (format-specific config) | Deferred — issue E (post-merge). |
| 4907490023 (broken-schema categorisation) | Fixed — permanent/temporary split on shared types (V3); poison cache: D1 → V3; pinned by tests (V8). |
| 4906690019 (header framing, robobario) | Not this PR — limitation documented (V7); unblocked by X1 context (landed with S5; issue D), post-merge. |
| review1 R1–R9 | All mapped: V2–V8 + S2. See §3 below. |

---

## 3. Traceability — 2026-12-schema-registry-enforcer.md Phase 2 rows retained

| Item | Source | Disposition |
|---|---|---|
| 2.1 config renames | review2 T3/T8; H2 | V2 |
| 2.2 content/transport split | review1 R7; review2 T11/4907490023 | V3 |
| 2.3 dialect default + trailing garbage + javadoc | review1 R1/R2/R4; review2 T13 | V4 (now in framing module) |
| 2.4 remote `$ref` disallow | review1 R3; D2 | V5 |
| 2.5 async coalesced fetch | review1 R6; D4 | V6 |
| 2.6 docs | review2 T2/T4/T6/T8/T12; review1 R8 | V7 |
| 2.7 test gap list (items 1–10) | review1 R9; review2 T11 | V8 |
| 2.8 client hardening | review1 R8a/R8b/R8d | V2 (folly folded in, not deferred) |
| "cannot re-express as payload-scope" replies | §4/A + §5 rows | **Obsolete** — V-D1 records the rescope; see V9 |

## 4. Definition of done

- S-phases all green on `main`; this branch rebased onto it; every V-commit green.
- 36 → green baseline + new module/plugin tests green per V-commit.
- proxy-user-reference, plugin-developer-guide, SPI javadoc consistent with code and with each other; docs render.
- PR description updated: scope statement (record-scope retained, framing module consumed, shared exceptions), breaking changes listed for #12 (config keys, metric label `temporary`, SPI merge artifacts, `CodecTag`), reviewers' table dispositioned (V9).
- Release notes (#12) draft updated by this PR's developer; #14 update filed post-merge (`2026-12-post-merge-mop-up.md`).
- Nothing pushed by the agent; push is the user's (sandbox). No force-push without explicit confirmation.

## 5. Risks

- **Rebase conflicts** (module merge touches every module list + docs) — budget for a conflict-only V1; verify ITs before substantive commits.
- **Split brain on exceptions**: any straggler `RegistryUnavailableException`/`SchemaEntry` in the plugin module after V2 → build fails loudly (good); grep sweep mandated.
- **Poison cache** (D1): only behaviour change with operational-surprise potential — fail-closed, bounded, documented (V3/V7), called out in PR body.
- **D2 disallow**: schemas using remote `$ref` stop working → `INVALID_RECORD`; called out in PR body + release notes; issue G for allow-list.
- **Scope creep temptation**: any suggestion to recast the plugin, add metrics, implement header framing, or touch SPI in this PR bounces to `2026-12-post-merge-mop-up.md` by rule (V-D5).
