# Plan — Post-merge mop-up

**Status:** proposed; nothing implemented. Supersedes `plan.md` §4 (Phase 3 issues), §6 (Phase 5 landing mechanics) and §8–9. Executed **after** `plan-validation.md`'s PR #13 is merged to `main`. Where it references SPI facts it assumes `plan-spis.md` (S1–S7) landed as planned.

**Namespaces after the 2026-12-15 restructure (supersedes references below):** the contracts were nested — `spi.record`, `spi.payload`, `spi.error` (the sealed hierarchy); `HeaderView` lives in `manipulation.records` and is the single header type of engine and both scopes; the engine's `RecordTransform` is now `RecordEditor`. Where this plan names an old path or type, read it against that layout.

**Governing constraint:** 0.1.0 (issue #12) is the release boundary. Anything in this plan marked **0.1.0** blocks the release notes for #12; the rest is ordinary follow-on work.

---

## 1. Landing mechanics (from plan.md Phase 5, updated)

- User pushes `main` (S-phases + PR merge); agent cannot push (sandbox). No force-push of shared branches without explicit confirmation.
- After merge: confirm the in-VM ITs (`FailClosedIT` with the `"temporary"` fixture, `SchemaRegistryEnforceIT`) green on CI; sweep `git grep -i 'dependen'` for stray category mentions and `git grep -i 'manipulation-payload-spi'` for stale module references in docs/config/ITs; verify `mvn -q verify` on `main`.
- Demo (`demo/schema-registry-enforce/run-demo.sh`) needs podman (KRaft + `cp-schema-registry`) — unavailable in this sandbox; verify via CI or by the user; demo docs must match final config shape.
- `review1.md`, `review2.md` stay untouched; `plan.md` gets a supersession header line pointing at the three new files (only permitted edit); this file and its siblings are working documents — commit or keep local at the user's discretion.

## 2. 0.1.0 release — #12 checklist (release notes source of truth)

Breaking/notable lines to fold into #12 (each already produced in an S/V phase; collect here):

- **Module merge (S1/M1, then restructured):** `manipulation-payload-spi` removed; payload-scope SPI types live in `manipulation-spi` as `io.github.tombentley.kroxylicious.manipulation.spi.payload` (the record-scope contract is `spi.record`, the shared failure model `spi.error`); `kroxylicious-api` is `provided` on `manipulation-spi` (plugin authors still resolve it transitively via `manipulation-records` — the SPI exposes records types — but the low-level SPI no longer drags it in directly).
- **Sealed hierarchy (S2a/H1):** `Category` + `category()` + factories removed; `PermanentTransformException` / `TemporaryTransformException` (non-sealed subclasses for structure); metric label `category=dependency` → `temporary`; unsupported third case = MAJOR.
- **ApplyTo (S2b/S2c):** `absent` → `onAbsentMember`; `to:` → `recordMember:`; `header(<name>)` → `headersWithKey(<name>)`; keyword case-insensitivity; member-target grammar settled (`recordKey`/`recordValue`/`headersWithKey(<name>)`).
- **`CodecTag` (S3/T1):** `codecId:String` deleted; `CodecTag(Class<? extends PayloadCodec<?>>, Object schemaKey)`; shading rule now load-bearing — *shaded copies of SPI-visible modules never corrupt, never match either*; `JsonCodec` tag now `(JsonCodec.class, null)`.
- **Exception propagation (S4/S-B):** nested payload-scope failures no longer flatten to permanent — temporary survives `ApplyTo`/`Chain` (response codes, `on: permanent` absorption, metric labels all flip accordingly); unknown exception types remain permanent.
- **Record context (S5/X1, landed):** `PayloadContext.topic()/partition()/subject()/headers()` default methods; `StageInput.topic()/partition()/subject()` (abstract — framework-implemented); `subject()` is `io.kroxylicious.identity.Subject` (stable model, **not** the deprecated `Identity` bridge) with `kroxylicious-identity-api` provided on `manipulation-spi`; `partition()` is boxed `Integer` on payload scope (null out-of-band) and `int` on record scope; `HeaderView` record (initially in the payload package, since unified and moved to `manipulation.records` as the single header type of engine and both scopes); semantics = current folded view; out-of-band ⇒ null/empty; **headers reading is additive (MINOR)**.
- **`Chain` plugin (S6/C1):** new composite payload plugin; `steps` config; case-preserved failure attribution `chain step k (pluginName)`; cycle guard; reuses the zero-marshalling rule across links.
- **Framing library (S7/F1):** new unfrozen module `manipulation-framing-confluent` (`ConfluentFraming`, registry client/cache, `SchemaEntry` as an open container — verbatim `rawSchemaType` + opaque compiled artifact, pluggable `SchemaCompiler` with AVRO/JSON built-ins —, content/transport shared exceptions); codecs land in their format modules when a consumer exists (`-json-jackson2`, `-avro-generic`); Apicurio = same family (4-byte `CONFLUENT_PAYLOAD` in v3, `contentId` default; ccompat with `globalId` mode for v2-era data) — configuration, not classes; **legacy v2 8-byte framing deliberately unsupported** (see G6 — fail-closed with documented migration path); **header framing unsupported** (issue D).
- **PR #13 content** (from validation plan): config keys (`requestTimeout`/`negativeCacheTtl` Durations, `onAbsentMember`, `recordMembers`), content-vs-transport split (D3 4xx permanent, D2 remote-`$ref` disallowed — call out loudly), poison cache (D1), 404 negative caching, header-framed records fail closed.
- **`ScriptedFailurePlugin`** `category: dependency|permanent` → `temporary|permanent` (test-support but shipped).
- **0.x policy** wording in README/release notes: 0.x remains frozen-union-additive unless the G3 decision (plan-spis.md) rewrites it — do not editorialize before the decision.

Also in #12: `docs/spi-compatibility.adoc` read-through against the merged module (packages, not modules), javadoc rendering check, module list grep (`records`, `spi`, `sdk`, `budget`, `format-json-jackson2`, `framing-confluent`, `plugins`, `test-plugins`, `it`), ap-compat gate activation decision (G4 — activate in the release commit), and "no known incompatibilities beyond listed breaks" statement.

## 3. Issues to file / update (from plan.md §4 Phase 3, re-numbered and re-scoped)

- **Update #14 (codec memo)** — the issue's assumptions have moved; edit it to record:
  - Framing codecs exist (format modules — `-json-jackson2`, `-avro-generic`); tags are class-typed (`CodecTag(CodecClass, registryId)`) — the memo's key grammar is now free; `schemaKey` semantics already in place.
  - Composition exists (`Chain`, S6): in-chain reuse works today for codec-aligned links (one decode for the pipeline) — for fused deployments this may make the memo unnecessary; the memo remains the only **ambient** mechanism.
  - Record context (S5 landed) removes the "payload scope cannot see headers" excuse; population from record scope remains the open question (enforcer is record-scope; it cannot call `read`/`as`): either recast the enforcer into a `Chain` (see next item), or grow a record-scope channel (new frozen surface), or accept payload-scope→payload-scope reuse only.
  - Decision framing for the issue: **(a)** drop #14 as satisfied-by-composition, **(b)** implement memo for cross-`ApplyTo` reuse with recast enforcer, **(c)** memo with record-scope hook. Each has the gates documented; benchmark evidence required before (c) is taken (new issue, below).
- **New issue — recast `SchemaRegistryEnforce` as a payload plugin + benchmark suite.** Triggered after landing; includes: enforcer as chain-compatible `PayloadTransform` (reference-identity on success — restores byte pass-through, kills the happy-path re-encode from the abandoned naive recast), demo/docs/configs showing `via: ApplyTo(chain([enforce, JsonRemoveProperties]))`, benchmark `recordValue` with unchanged/changed downstream flows (1-decode validation), and the decision of whether to delete the record-scope enforcer or keep both as documented alternatives. **This is the intended delivery of the motivating case in #14 if #14 is dropped as (a).** Also at that point, re-review `SchemaValidation`: the Avro trailing-garbage rule migrates into the Avro codec's `read` (per the F recipe) and JSON parse strictness into `ConfluentJsonCodec`; the façade then shrinks to the enforcer-facing surface or is deleted — framing keeps the open `SchemaEntry`, the `SchemaCompiler` built-ins, the envelope and the exception split regardless of scope outcome.
- **Issue D — header-framed wire format (robobario).** Unblocked by S5 (landed; payload-scope framing from headers); includes: `HeaderIdFraming` in the framing module **parameterized on header name and id width (int32/int64)** — this covers both Confluent header framing and Apicurio `apicurio.{key|value}.{globalId|contentId}` (v3, 8-byte BE long) with no new classes; `HeaderIdFramingAvro/JsonCodec` classes (own tag classes — class-based identity makes this clean), `recordMembers: [headersWithKey(<name>)]` support in the enforcer, accept-both vs framed-only framing negotiation, docs.
- **Issue C — subject/topic enforcement.** Partially unblocked: subject arrives via context (X1, landed); the `{topic}` axis needs StageInput topic — also landed (same phase). Remaining: the configured-subject knob (`GET /schemas/ids/{id}/versions` — verify on Confluent **and** Apicurio ccompat before committing; per-id cacheable; no SPI change) versus automatic `{topic}-key`/`{topic}-value` derivation from the now-exposed topic. Decide (1) vs (2) after the endpoint is verified.
- **Issue B — config naming norms.** Unchanged; datapoints now include `recordMembers`, compact durations, `onAbsentMember`, envelope grammar.
- **Issue E** — format-specific validator config (`validateFormats: true`, Avro logical types) — untouched.
- **Issue F** — plugin metrics — natural fit for the framing module + plugin (cache hits/misses/size, fetch outcomes, poison hits, coalesced-fetch collapsed counts once V6 lands).
- **Issue G** — remote `$ref` allow-list (marker real-world demand first; D2 disallow stands by default).
- **Issue H** — filter-level retry/backoff for temporary failures — unblocked by S-B hierarchy; wait for PR merge + 0.1.0; design questions as recorded (idempotency/purity declaration, budget interplay, config surface, metrics).
- **New issue — third-party codec authoring guide hardening.** The class-typed tag's shading rule is load-bearing and untested in the wild; add: codec-conformance quickstart, "don't shade SPI-visible modules" rule with a compile-time/javadoc lint suggestion, worked `GenericRecord`/`DynamicMessage` tag example, `SchemaResolver` contract docs for registry-scoped codecs.
- **New issue — G3 decision support.** Prep for the #12 review: written options for 0.x semver policy (keep documentary 0.x-additive + activate japicmp; or rewrite to true semver with breaking minors) with costs/benefits; owner: Tom/#12 reviewers.

## 4. Post-merge verification & landing

- CI green on `main` post-merge (all modules; ITs in-VM); release branch cut per repo convention (direct commits on `main` for docs-level fixes; PRs for code).
- `api-compat` activation: in the 0.1.0 release commit itself (`-Dapi.compat.reference.version=0.1.0` wired into release docs); first release publishes the baseline everything-after compares against.
- Tag `0.1.0`; release notes = the collected #12 list; announce SPI-visible breaks loudly (plugins rebuild once for 0.1.0; this is the cheapest it will ever be).

## 5. Explicitly not doing

- The cross-step **memo** — revisited only under the re-scoped #14 with chain-deployment evidence in hand; committing to it blind is how engines ossify.
- Recasting the enforcer **in the validation PR** — already decided (V-D1); here it's the benchmark-led follow-up, not an assumption.
- Record-scope **topic exposure** beyond what S5 added (`StageInput.topic()`) — that's issue C's decision, gated on endpoint verification.
- Rewriting `review1.md`/`review2.md`/`plan-manipulation.md` content — records stay records; update links only.
- Any change here that would need the freeze to be wrong — if something shows up that breaks the just-frozen 0.1.0 contract, it waits for the next MINOR/MAJOR, no exceptions.
