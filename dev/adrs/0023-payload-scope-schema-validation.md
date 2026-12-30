# 0023. Payload-scope schema validation supersedes record-scope enforcement

Status: Accepted; parse path amended by 0027 (validation on deframed members; the head strips framing);
validation step reworked by 0029 (`SchemaRegistryValidate` → `SchemaValidation`; tree-only, carried entry
authoritative, `service:` dropped)
Date: 2026-12-21 (decided 2026-12-17 – 2026-12-18)
Origin: `dev/plans/2026-12-format-extraction.md` (deleted; see git history; steps 1–10 and 12
landed as `8a6873d`…`cbcccec`, `a3ef93b`); owner decision 2026-12-17/18 to reopen ADR 0018 with no benchmark gate; release notes
for 0.1.0 (#12). Builds on ADR 0021 (the two-phase compiler contract) and ADR 0022 (the presence
model whose `Value | Problems` vocabulary the parser returns)

## Context

`manipulation-framing-confluent` had exactly one consumer: the record-scope `SchemaRegistryEnforce`.
Two validation implementations would have meant every bound, locator, escape and failure mapping
implemented twice, drifting apart; validation as an ordinary payload stage has nothing to benchmark
against — which dissolved ADR 0018's premise. Owner decision (2026-12-17): reopen and supersede it,
no benchmark gate; a non-gating benchmark is filed (#40).

## Decision

1. **Validation belongs in the payload pipeline as an ordinary stage.** The record-scope
   `SchemaRegistryEnforce` is deleted, not recast. Validation ships as the payload-scope
   `SchemaRegistryValidate` plugin nested in `ApplyTo` on `recordKey`/`recordValue`. A conforming
   member is returned **reference-identical** (the framing read inline; no copy, re-encode or write).
   `Null` members pass without inspection or framing; zero-byte (`Empty`) members fail with
   `SchemaConformanceException` (fail closed — zero bytes is not conformant); the plugin never
   returns `Clear`.
2. **One head operation, problems as data.** `spi.payload.PayloadParser<T>.parse(ByteBuffer,
   ParseOptions) : Result<T>` — bounded and deterministic (problems sorted by `(locator, code)` and
   truncated; `maxProblems` clamped to `1..ParseOptions.MAX_PROBLEMS` = 10); `ValidationProblem`
   self-bounds (truncates `code`/`locator`/`message` to 64/256/512, escapes control chars) and
   `ParseOptions` carries only `maxProblems` and namespaced `long` format limits (`0` disables;
   negatives rejected). Parsers never throw for non-conformance and never produce `Clear`.
   `SchemaConformanceException` (a sibling of `RegistryContentException` — permanent, never
   poison-cached as registry content) carries the capped, defensive-copy problem list and a joined
   message; step attribution comes from the pipeline.
3. **Messages never carry payload content.** Artifacts synthesize `ValidationProblem.message` from
   the failing keyword plus a static description — never the validator's or decoder's text
   (networknt's bundle embeds payload values and property names; Avro decoder exceptions can embed
   lifted bytes). The RFC 6901 `locator` (property names, bounded, escaped) is the one accepted
   residual — documented as a risk row, not re-derived. `code` is a keyword token for
   logs/attribution, never a metrics label. `recordErrors` and logs carry keyword + bounded,
   escaped locator only.
4. **Artifacts are compiler products, resolved through the runtime's plugin registry** (ADR 0021).
   Compilers are `@Plugin`s, `ServiceLoader`-discovered; no config is bound at the enumerated site.
   At fetch, the client compiles once per loaded compiler for the raw type; the entry carries a
   `TreeType → artifact` map; per-flavor outcomes live inside the entry and are poison-cached per
   (id, flavor). Identical `(rawSchemaType, TreeType)` capability fails startup naming both classes
   and code sources; two loaded compilers reporting the same `TreeType.name()` fail configuration;
   an unknown `treeType:` fails configuration listing supported names; absent `treeType:` with more
   than one loaded compiler per raw type fails configuration naming the candidates. A lone
   third-party compiler replaces the shipped one for its flavor — startup-logged only; the
   "built-ins always win" rule is gone (the classpath-ownership accepted risk, ADR 0022).
5. **Compiler configuration is scope-resolved, whole-config replacement.** Built-in defaults <
   filter-wide (`compilerDefaults` on the `SchemaRegistryClientFactory` named service) < step
   (the validation step's own `compilerDefaults`, a sibling of `service:`). A narrower entry replaces
   the broader entry for that compiler **as a unit** — no field merging; unrestated fields take
   built-in defaults, never broader values. Unnamed compilers keep the broader wiring;
   unknown/duplicate/unbindable entries fail startup naming the entry. Each scope binds strictly at
   parse time and initialises bound wirings exactly once before first use, through one shared
   two-phase path (`initialize` → opaque, value-equal wiring token → `create`); an unbound compiler
   runs as-is and pays nothing. Scope knobs ride `ParseOptions.formatLimits`
   (`avro.maxDeclaredItems`, `avro.preFlightWalk`) — never per-record.
6. **Per-library pins and shapes.** networknt moved 1.5.9 → the latest 2.x (Jackson 2 / Java 8+;
   2.0.8 at writing; the 3.x line is Jackson 3 / Java 17 and is out of scope): no error codes
   (`code` = `Error.getKeyword()`), `failFast` is per parse call, absent `$schema` ⇒ 2020-12,
   unrecognised `$schema` fails compilation, remote `$ref`s are never resolved (the library
   default), annotation collection stays off, and the codec and parser share one strict-mapped
   `JsonFactory` with pinned `StreamReadConstraints`. Avro: two passes by default — an
   allocation-free `BinaryDecoder` walk bounded by `avro.maxDeclaredItems` (default 1,000,000;
   `0` disables) and `MAX_AVRO_DEPTH` (1024) before any materialising read; trailing bytes are
   rejected (`("trailing-garbage", "/", n + " trailing byte(s)")`); an undecodable datum maps to
   `("decode", "/", "payload failed to decode")`; the walk-off toggle exists only as an OOM
   opt-out for trusted, profiled deployments (default on, unconditionally); the double-decode cost
   is accepted (a fused budgeted `DatumReader` is #39); locators stay `/` (path-tracking is #38);
   `StackOverflowError` from `parse()` maps to a permanent, step-attributed failure.
7. **SPI changes are additions only** (owner decision): `spi.payload.PayloadParser`,
   `ValidationProblem`, `ParseOptions`; new `spi.error.SchemaConformanceException`; the sealed
   `Payload` cases, `Result.Clear` and the presence-aware `PayloadTransform` come from ADR 0022.
   Recorded in `docs/spi-compatibility.adoc` (`[#pre-freeze-changes]`). No presence-policy rework
   here.

## Consequences

- The record-scope enforcer and its tests are deleted; validation carries the semantics
  (presence-aware: `Null` reference-identical, `Empty` fails). New unfrozen modules:
  `manipulation-schema-model` (the schema model below any framing family and above any format; not
  a plugin) and `manipulation-format-avro-generic` (compiler + parser artifact only).
  `manipulation-framing-confluent` drops `org.apache.avro` and `json-schema-validator`.
- Migration hazard, restated in the user guide and for the release notes: a *valid* configuration
  with no `FailOnNull` gate passes tombstoned members silently; stale `recordMembers` / `members` /
  `onAbsentMember` keys fail binding (the loud backstop).
- The message-content rule is project-wide guidance for validator-backed plugins (plugin-developer
  guide, "What a failure message may not contain"). Codec messages carry the same bug class and
  stay the codec plan's problem — recorded so it is handled there.
- Follow-ups filed: #37 (framing⇄registry config-time check), #38 (path-tracking locator), #39
  (fused budgeted `DatumReader`), #40 (non-gating benchmark), #41 (tree-reuse via a held flavor
  codec), #42 (metrics codes), #43 (header-target validation); #34 rebased into canonical
  cross-registry format naming.
- ADR 0018 is superseded (Status line amended). ADR 0014 is superseded in part (flavour
  coexistence per token; duplicates fail startup). ADR 0016 is superseded in part (the
  duplicate-capability and format-before-consumer reversals; Status line amended).
- The 0.1.0 release-note addenda are deliberately deferred to the release session (owner decision
  recorded in the plan); the presence addenda are drafted in
  `dev/plans/2026-12-post-merge-mop-up.md` §2. This ADR is the durable record of the validation
  model; the plan it concludes is deleted in the final PR.
