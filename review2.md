# Review 2 — PR #13: Schema registry enforcer — Tom's review, triaged and decided

Companion to `review1.md` (which reviews the PR design *without* Tom's review). This doc captures Tom's review of PR #13 — his review body and 10 inline comments, plus one note from the PR developer (robobario) — together with the per-comment analysis and the decisions taken in the triage session on 2026-12-14. The amalgamation of the two docs happens later; nothing here is done yet.

**Sources.** PR <https://github.com/tombentley/kroxy-record-manipulation/pull/13>, branch `schema-registry-enforcer`, head `6f5edd5` (two commits: `c111dce` feat(schema-registry), `6f5edd5` docs(demo)). Review `6323571834` (tombentley, COMMENTED, 2026-12-14T01:56Z) and review `6322723880` (robobario, COMMENTED, body empty, 2026-12-13T22:52Z). Local worktree of the PR head at `/tmp/pr13` (detached `6f5edd5`); the main checkout is on `main` at `f1c260e`.

**Status key.** `DECIDED` = confirmed in the triage session. `PROPOSED` = analysed and recommended in that session, not yet confirmed or implemented. `INFO` = answer to a question; no change required beyond maybe docs/reply. `ISSUE` = agreed the action is a follow-up issue, not this PR.

**Nothing has been implemented.** The triage session ended with the scope question unanswered; no files, issues, commits, or PR replies have been made yet. The intended end-state is sketched at the bottom.

## Tom's review body — high-level vs low-level API interaction

> "Some of the comments here are really about the existing code, and not really about this plugin. The rest are all relatively minor. … This is a high level filter, because it consumes the whole record. In order to do its job it has to fetch schemas and deserialize bytes. The schema fetches are cached (great!), but the deserialized bytes are discarded. Any later low level API plugins would have to deserialize again. It would be nice if we could avoid that cost."

**Analysis.** The concern is legitimate, and nothing in today's machinery can avoid the cost:

- Payload-scope steps never run at the pipeline root; they nest one level deep under `ApplyTo`, which mints a fresh `Payload` per member per invocation.
- A tree produced inside one `ApplyTo` dies with it. The record carries only bytes between record-scope steps, so a later `ApplyTo`/payload-scope plugin re-parses from scratch no matter what this plugin does.
- The zero-marshalling rule (`PayloadContext.read`, `Payload.as`) only helps within a single payload-scope step chain.
- The record-scope SPI (`StageInput`/`RecordEdit`) has no channel to attach a parsed tree to a record for later steps.
- Additionally the plugin cannot be re-expressed as a payload-scope step: `ApplyTo` wraps any nested failure as `TransformException.permanent`, so the registry-unavailable → retriable `UNKNOWN_SERVER_ERROR` categorisation (this plugin's most valuable property) would be lost.

The real fix is an engine/SPI-level design: a per-record codec memo (valid only for the record's processing lifetime, honouring never-retain and never-share-across-threads), consulted by `PayloadContext.read` / `Payload.as`, plus framing-aware Confluent codecs (`confluent-avro`/`confluent-json`, `schemaKey` = registry id) for payload-scope plugins. That is a proposal in its own right, touching `manipulation-payload-spi`/`manipulation-filter`, not this PR.

Also noted while verifying this: the javadoc claim "Avro payloads are decoded, not materialized: decoding discards values as it goes" (`SchemaRegistryEnforce.java:73-76`) is wrong — `GenericDatumReader` builds a full `GenericRecord` graph per record and then discards it. Avro has no validate-only reader. (Same finding as review1.md bug 4.)

**Disposition (PROPOSED).** File an issue "cross-step parse reuse for record-scope and payload-scope plugins", citing this plugin as the motivating case and the zero-marshalling rule as the in-chain precedent. In this PR: fix the misleading javadoc sentence only; no SPI/engine changes. Do **not** hand-roll a skipping Avro decoder.

## Inline comments

### 4907386449 — `demo/schema-registry-enforce/README.md:17` — docs rewording (Tom)
Tom suggests the client hand-frames values so records "reach the proxy without any client-side serializer masking the result. This is necessary to demonstrate the case where the records are not schema-valid."
**PROPOSED: accept verbatim.** Trivial docs edit.

### 4907398051 — `docs/proxy-user-reference.adoc:378` (`negativeCacheTtlMs: 30000`) — use `30s` duration format? (Tom)
**PROPOSED: yes, switch.** There is no reason not to; Kroxylicious binds `Duration` in plugin configs from compact spellings (e.g. `ConnectionExpirationFilterConfig.maxAge`, `shiftTimestampBy: 5m`), and compact durations are the project's own convention. Change the service config to `requestTimeout: 2s` (default `2s`) and `negativeCacheTtl: 30s` (default `30s`, `0s` disables), dropping the `*Ms` suffixes (sub-millisecond rejected as everywhere else). Update `SchemaRegistryClientFactory`, `SchemaRegistryClient` (ms longs → `Duration`), proxy-user-reference, the demo (`proxy-config.yaml`), and the unit tests. Also a datapoint for the naming-norms issue (#below).

### 4907404876 — `docs/proxy-user-reference.adoc:399` — are we caching validators, schemas, or both? (Tom)
**PROPOSED: clarify docs; no behaviour change.** Answer: both, in one entry. The cache holds compiled `SchemaEntry` objects keyed by id — each bundles the parsed Avro `Schema` or the compiled `JsonSchema` validator — no TTL (registry ids are immutable), LRU-bounded by `maxCacheEntries`; "id not registered" (404) responses are cached separately for `negativeCacheTtl`; errors other than 404 are never cached. Rewrite the bullet to say exactly that ("validators are compiled at fetch time" stays, but state where they live: one cached `SchemaEntry` per id holds schema + compiled validator).

### 4907409997 — `docs/proxy-user-reference.adoc:408` (subject enforcement) — future extension of this plugin or a separate plugin? (Tom)
**PROPOSED: same plugin, behind an optional config key; not this PR.** Topic visibility is the blocker: steps genuinely cannot see the record's topic today (`StageInput` carries no topic; `BatchView` none either). Two routes:

1. Configured subject: `subject: orders-value` in the step config; the plugin calls `GET /schemas/ids/{id}/versions` (exposed by both Confluent and Apicurio ccompat) and checks the configured subject is listed. Cacheable per id; no SPI change. Tight coupling to Proxy User bookkeeping (subject name must be repeated at each manipulation), but simple and honest.
2. Automatic: derive `{topic}-key`/`{topic}-value` needs the topic exposed to steps — an additive SPI change to `StageInput`, compatible with the add-only policy that takes effect from the freezing release. Bigger, deferred decision.

Recommend tracking in one issue covering both options; answer Tom: leaning (1) as an optional `subject` knob on this plugin, with (2) if/when SPI topic exposure lands. Verify the `/schemas/ids/{id}/versions` ccompat endpoint on Apicurio before committing to (1).

### 4907419269 — `SchemaRegistryEnforce.java:41` — does this work with Apicurio registry's `c_compat` endpoints? (Tom)
**INFO: yes, with configuration, and it should be documented.** The client issues `GET {base}/schemas/ids/{id}` with `Accept: application/vnd.schemaregistry.v1+json` — that *is* the ccompat surface. Pointing `url` at Apicurio's ccompat base (e.g. `http://host:8080/apis/ccompat/v7`) yields the same 2xx/404 split and a `schemaType` field (AVRO/JSON/PROTOBUF; absent ⇒ treated as AVRO, matching legacy Confluent). Caveats to document: ccompat must be enabled, Basic-auth only (no mTLS/OAuth yet), and Java heap/SSL concerns are out of scope. **PROPOSED: document** in proxy-user-reference and the `SchemaRegistryClientFactory` javadoc ("Confluent ccompat-compatible registries, including Apicurio"); no code change; verify the 404 pass-through and `schemaType` handling with the MockRegistry-based ITs.

### 4907428494 — `SchemaRegistryEnforce.java:83` (`members: [value]`) — "foxed me initially… `recordMembers:` or `validateMembers: recordValue`… applies to the low level API too" (Tom)
**DECIDED (this session): keep `members` for now, open an issue to fix it here and in the filter's config.** The issue should settle the member-target naming norm once, for this plugin, `ApplyTo` (`to:`), and any other member-selection keys in the filter config — e.g. `recordMembers` (verb-free, my lean) vs `validateMembers` (action-naming) vs keeping bare `members`. Tom's "this comment probably applies there too" is in scope for that issue. Not renamed in this PR.

### 4907440286 — `SchemaRegistryEnforce.java:84` (`absent: skip`) — naked `absent`; suggests `onAbsentMember`; "put a bit of thinking into the norms … getting that right up-front" (Tom)
**DECIDED (this session): rename `absent` → `onAbsentMember` everywhere in this PR — this plugin *and* `ApplyTo`** (`ApplyTo` keeps `skip|fail|clear`; this plugin keeps `skip|fail`). The deeper ask — a written norm for the filter/plugin config surface (member-target keys, absent-policy keys like `onAbsentMember`, duration spellings, enum casing and spellings, `required` conventions, one naming strategy per axis) — is **PROPOSED as its own issue/PR**, debated once and applied everywhere, feeding the `members` issue above and the duration decision. Also worth one line in the norms issue: when is a `clear` absent-policy legitimate (headers vs key/value). Doing the rename now is safe — the freezing release has not been designated, so config keys are not yet frozen in practice.

### 4907453828 — `SchemaRegistryEnforce.java:186` (`TransformException.dependency(...)`) — "I dislike `dependency` vs `permanent`. Either just `permanent`/`temporary`, or enumerate causes (`unavailableDependency`)" (Tom)
**DECIDED (this session): rename the second category to `temporary`** — `permanent` / `temporary`, a true adjective pair, no Java-keyword flavour. Scope (pre-freeze, so now is free): `Category.DEPENDENCY` → `TEMPORARY` in `manipulation-spi`; `TransformException.dependency(...)` factories renamed (`TransformException.temporary(...)`); `DEPENDENCY_CATEGORY` in the filter (`manipulation.errors{category}` label becomes `temporary`); every doc/javadoc/test reference (`proxy-user-reference.adoc` KIP-467 and metrics sections, `plugin-developer-guide.adoc`, plan docs, ITs, the PR's own javadoc/docs); `OnError`'s `on: permanent|any` config spelling is unaffected. Rejected alternatives: `transient` (fine semantically, echoes the Java keyword — user's call was `temporary`); enumerate-causes enum (`unavailableDependency`, …) — open-ended taxonomy, more API churn than it buys; keep `dependency` with a documented asymmetry — rejected by Tom explicitly.

### 4907469236 — `SchemaRegistryEnforce.java:190` (`checkJson`) — consider format-specific configuration (future) (Tom)
> "For the future: We should consider allowing format-specific configuration. For example with JsonSchema validators by default treat `format` as an 'annotation', rather than being validatable. Allow users to tweak which json schema keywords get validated seems useful."

**ISSUE, not this PR.** Agreed and deferred. Capture: networknt treats `format` as annotation unless formats are enabled; an opt-in (e.g. `validateFormats: true` inside a `jsonSchema:` block) is the obvious shape; Avro logical types could grow similarly. File an issue; the docs already note fail-closed hard fail for unsupported types, so nothing here constrains the future knob.

### 4907490023 — `RegistryUnavailableException.java:12` ("retrying later may succeed") — true for a 200 we could not parse? (Tom)
> "The schema id in the record is immutable and in Apicurio at least contentIds are immutable."

Tom is right; this is the one real correctness gap in the failure taxonomy (mirrors review1.md's "registry-held-but-broken schemas" note and reaches the same conclusion). **PROPOSED: split registry-content failures from transport failures.** Registry-content = non-2xx-with-unusable-body, a body that is not JSON, no textual `schema` member, an unparseable Avro schema, an uncompilable JSON schema (including a `$schema` IRI networknt doesn't recognise). These are deterministic for an immutable id; retrying can never help; the record references an unusable schema; failing **permanent** (`INVALID_RECORD`) is the honest, fail-closed signal. Transport = connect failure, timeout, I/O, 5xx: genuinely transient, keep **temporary** (was `dependency`) → retriable `UNKNOWN_SERVER_ERROR`. Changes: the `RegistryUnavailableException` javadoc (drop/qualify the "retrying later may succeed" line), `SchemaEntry`'s throws for parse/compile, the `check(...)` catch sites and `TransformException` factory used, proxy-user-reference's failure-category bullets, and the tests that assert categorisation. **Open sub-decision (flag, don't silently pick):** should content failures also be cached for `negativeCacheTtl` (a "poison" entry) so a hot topic doesn't re-fetch + re-compile per record? Recommend yes, reusing the existing knob/metric, but it is a behaviour change and deserves an explicit call.

### 4906690019 — `SchemaRegistryEnforce.java:55` — "confluent also looks to support headers nowadays" (robobario, developer note)
**ISSUE + docs note, not this PR.** Confluent added header-carried schema-id framing as an alternative to the magic-byte envelope. Two consequences: (i) follow-up issue for header-framed support (distinct framing semantics; decide header name(s), whether to accept both, and what `members:` means when the id itself lives in a header); (ii) until then, header-framed records fail with "not in Confluent wire format" — **document this limitation explicitly** in proxy-user-reference, because it can be operationally surprising (plugin rejects everything from a cluster using header framing).

## Verified-accurate javadoc fix (not a review comment, but falls out of the above)

`SchemaRegistryEnforce.java:73-76`: replace "Avro payloads are decoded, not materialized: decoding discards values as it goes, so the check costs one decode pass per member" with an accurate statement — one decode pass per member via `GenericDatumReader`, which materialises a `GenericRecord` graph that is immediately discarded; reuse across records is not possible for GenericRecord, only the schema/validator is cached. (Also review1.md bug 4; a cache of the `GenericDatumReader` itself in `SchemaEntry` is possible if this approach is kept — see review1.)

## Decisions taken in the triage session (2026-12-14)

1. **`members:` stays** for now; open an issue to rename it here and in the filter's config (member-target keys: this plugin, `ApplyTo.to:`, and friends).
2. **`TransformException` category `dependency` → `temporary`** (paired with `permanent`), everywhere, before the freezing release.
3. **`absent:` → `onAbsentMember:` everywhere** — this plugin and `ApplyTo` — in this PR.
4. Scope of implementation for the other items: **undecided** — the session ended before the scope question was answered.

## Proposed end-state (nothing done yet)

- **This PR**: items 4907386449 (README), 4907398051 (Duration spellings), 4907404876 (docs clarity), member/`onAbsentMember` renames incl. `ApplyTo`, `dependency` → `temporary` rename (or a sibling PR before the freezing release if preferred), 4907490023 categorisation split (+ optional poison cache), javadoc decode-cost fix, header-framing limitation line in proxy-user-reference.
- **Issues to file**: cross-step parse reuse (Tom's top-level); config naming norms (durations, member-target keys, `onAbsent*`/`onNonConform*` shapes, enum spellings) — absorbs the `members` rename; subject enforcement; Confluent header framing; format-specific validator config (`$schema`/format keyword).
- **Replies on the PR**: short per-comment dispositions once scope is confirmed; likely `gh api .../comments/{id}/replies`, not formal re-review.
- **Docs**: proxy-user-reference failure-category section and the "Enforcement is by schema id only" bullet updated to match whatever lands.

## Relationship to review1.md (for amalgamation later)

- Same recurring theme: the broken-schema/registry-held-content categorisation (review1 "smaller item"/categorisation note ≈ 4907490023) — both sessions conclude `dependency`/`UNKNOWN_SERVER_ERROR` is wrong for immutable, unparseable registry content; permanent is the honest signal. Decide once, implement once.
- `GenericDatumReader` materialises + per-record allocation (review1 bug 4) ⊃ javadoc inaccuracy above (this doc). Same fix site.
- Review1's "`members`/`absent` is the one decision hard to change later" is the same territory as Tom's 4907428494/4907440286 — one norms issue should settle naming for both, including review1's `members: [{member: value, absent: fail}]` shape question (out of scope for the plain rename decided here).
- Not raised by Tom, only in review1: `$schema`-absent default bug, trailing-garbage acceptance, remote-`$ref` SSRF/no-timeout, blocking HTTP + no in-flight coalescing on the assembly thread, `SchemaRegistryClientFactory` test gap. Those stay with review1's disposition.
