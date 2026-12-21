# Plan — Domain validation for Avro/Protobuf payloads (`{path, check}`)

**Status:** proposed 2026-12-21. Companion plans: `2026-12-domain-validation-avro.md`,
`2026-12-domain-validation-protobuf.md` (scheduled) and `2026-12-domain-validation-json.md` (demand-gated, not
scheduled). Depends on `2026-12-path-core.md` (the selection core and the ADRs filed from it) and, per format,
on the path binding landed by the masking work (`manipulation-avro-path` / `manipulation-protobuf-path`).

**Goal.** A Proxy User declares, for a payload member, a list of *validations* — `{path, check, message}`
entries — and the pipeline evaluates each check against the position(s) the path selects. The check is a
boolean predicate written in **CEL**; if it does not hold, the record fails with a `ValidationProblem` whose
message is the entry's **static** configured message. Worked example:

```yaml
- path: $.card.number
  code: card-number-format
  check: "value.matches('^[0-9]{12,19}$')"
  message: card number must be 12-19 digits
```

This is business-domain validation — postcode formats, phone formats, numeric bounds, cross-field invariants —
complementary to `SchemaRegistryValidate` (shape, typing, decodability) and to JSON Schema (footguns and
structure): schema validation cannot say *this postcode is well-formed for GB*; it can only say the field is a
string. Confluent's own answer to this gap is protovalidate/buf.validate; this plan is the same idea, driven by
the Proxy User, not by the producer, and fail-closed at the proxy.

**Non-goals.**

- **No expression language in the selector.** v1 is the path-core Tier-0 grammar only (`$`, `.name`,
  `['name']`, `*`, `..name`, `..*`, `[n]`). `where:` predicates are demand-gated and bind the internal seam;
  functions/projections/filters are rejected for paths, permanently (`path = address, expression = logic`; see
  `2026-12-path-core.md`).
- **No scripting, no I/O, no external calls** in checks. No network, no filesystem, no lookups. The record path
  never blocks.
- **No Java validator plugin in v1.** The `Check` SPI is format- and engine-agnostic (a Java backend is
  mechanically possible), but no free-form-Java backend ships until a named requirement demands it — pure CEL
  plus (demand-gated) registered CEL function packs cover the realistic cases (see Decision 4).
- **No mutation.** Validation never writes the tree; on success the member is reference-identical; there is no
  "fix-up" mode.
- **No JSON in v1** — see `2026-12-domain-validation-json.md` (demand-gated; the marginal value over JSON
  Schema is narrower and none of the selection machinery exists there yet).
- **No observe-only/report-only mode** in v1 (fail or pass, that is all). Demand-gated follow-up; the design
  (problems are data) makes it one flag.
- **No coercion-to-position, no re-encode.** Read-only; strictly less machinery than masking or field
  encryption.

## Settled decisions (pre-plan thrash, 2026-12-21; forks flagged ⚑ for owner sign-off)

⚑ marks the decisions that need the owner's explicit confirmation before task 1 (all have a recommended default
so the plan is actionable; see "Owner sign-off points").

1. **Read-only, fail-closed, problems are data.** Any failing check fails the member permanently with one
   `ValidationProblem` per failing entry (capped like schema conformance, 10 max). Problems ride the same
   channel as conformance failures — **`SchemaConformanceException`** ⚑ (reuse) — same `INVALID_RECORD`
   mapping, same absorption semantics, zero SPI growth. Success ⇒ member returned reference-identical.
2. **Predicate + static message (message policy option A). ⚑** The CEL expression is a **boolean predicate**;
   the failure message is the entry's **static configured `message`**, verbatim. The expression cannot
   contribute to the message; the no-record-content-in-failure-messages rule (docs,
   `con-errors-and-failure-semantics.adoc`) holds **mechanically**, not by author discipline. The configured
   `code` is a machine token for logs/`recordErrors` (never a metrics label; metric cardinality is
   `{plugin, outcome}` only). Rejected alternative (option B): a message-returning expression — richer messages,
   but it embeds attacker-controlled bytes in `recordErrors` and logs and can only be held by convention; the
   SPI is shaped so B can be added without a wire break (`CheckOutcome`, not `boolean`).
3. **Neutral `CheckValue` model — lossless-or-fails, lazily per matched position.** One internal sealed model
   used by every format converter and every check backend:
   `Null | Bool | Int(long) | Uint(BigInteger) | Double | Decimal(BigDecimal) | String | Bytes |
   Timestamp(Instant) | Date(LocalDate) | List<CheckValue> | Map<String,CheckValue>` (declaration order;
   map keys canonicalised as strings: integers canonical decimal, bools `true`/`false` — the same rule the
   Protobuf binding uses for locators). Conversion failure (e.g. invalid UTF-8 in an Avro `Utf8`) is a permanent
   failure naming locator + position type, never bytes. `Decimal` exists in the model (exact); CEL has **no
   decimal** — decimals convert to CEL `double` there, exact for `|v| < 2^53`, documented approximation
   otherwise (exact-equality checks on decimals are meaningless in CEL; bounds and formats are fine; exact
   decimal predicates are a demand-gated custom-function follow-up). `Uint` (protobuf) maps to CEL `uint`
   (exact to `2^64-1`). Nothing narrows silently: `float→double` is lossless; `int64→CEL int` is exact;
   `double→float` never happens.
4. **CEL is the only expression engine in v1; Java escape hatch is a seam, not a surface.** `dev.cel:cel`
   (pinned; ~0.11.x line) is a dependency of `manipulation-validation-check` only. Checks **compile at
   artifact-build time** (see Decision 6), never per record; cel-java's type checker plus the compiled
   descriptor/conversion context give **startup-grade errors reported as configuration failures** (naming the
   entry index), not mid-traffic surprises. Constraints, all recorded: RE2-backed regex (no ReDoS; #35 stays
   irrelevant), structural termination (no recursion; comprehensions bounded by real collection sizes; 1024
   depth cap in the walk), **no evaluation cost budget in cel-java** (cel-go has one; we do not — safety rests
   on the above plus a **4 KiB source cap** on expressions). Library-backed checks (e.g. libphonenumber for
   real phone validation) arrive, if ever demanded, as **registered custom CEL functions** — typed,
   compile-time-checked, still terminating — never as free-form Java in the expression. The free-form Java
   backend ships only against a named requirement, as its own plugin, behind the same `Check` SPI.
5. **Tier-0 selectors only; checks see `value` and `this`.** The check expression is compiled against an
   environment with two variables: `value` — the converted selected position (type-checked per position-type
   signature), and `this` — the whole converted document (so "end ≥ start", "splits sum to total" need **no**
   grammar change and **no** cross-path selection). One entry = one position-kind = one message; cross-field
   invariants are expressed over the parent/root position, not over two paths.
6. **Paths are validated against the schema at artifact-build time — statically, always.** Tier-0 selectors are
   *schema-enumerable*: every position they can match is decidable from the compiled schema, before any record
   is seen. At the same boundary where the registry artifact is compiled and poison-cached (per `(schemaId,
   flavor)`), each validation entry is **type-checked once per candidate position-type signature**; compilation
   failures are configuration failures naming entry + schema id, cached with the artifact. **Zero candidate
   positions anywhere in the schema → the artifact is poisoned** (permanent failure naming the entry and
   schema id) — a validation path that can never match is a config bug, surfaced at first use of the schema,
   never mid-traffic. With a pinned schema/subject at startup, the identical check runs at startup. This is the
   decisive advantage over Jayway-style evaluation, and it is only possible because the grammar is static.
7. **`onNoMatch` is a per-entry knob, default `fail`. ⚑** Zero matches *in this record* (e.g. `..cvv` finds
   none in *this* datum — distinct from zero schema-wide candidates, Decision 6) means silently no validation
   happened. For validation that is fail-closed's opposite number, so the default fails the record;
   `onNoMatch: pass` opts out and emits `manipulation.domainvalidation.unmatched{plugin}` (bounded labels).
   (The masking plans keep no-match⇒identity silently — right for masking, but the same hazard exists; a
   metric/log note there is flagged in Open questions, not decided here.)
8. **Ordering: conformance first, domain validation second, masking/encryption last.** Business checks run on
   conforming data (post-`SchemaRegistryValidate`), before anything destroys the values being checked
   (`AvroMask`/`ProtobufMask`, `FieldEncrypt`). The plugins cannot enforce ordering across steps; the developer
   guide and the proxy-user-reference state it, and example configs show it.
9. **Unmatched-at-runtime problems never carry values; messages never carry values — end of story.** The
   `ValidationProblem` bounds/escaping apply unchanged; locator (RFC 6901, property names) is the accepted
   residual, exactly as for schema conformance. A check that *wants* to say "got X" is rewriting into option B
   and inherits its policy problem — hence Decision 2.
10. **No SPI changes; new internal modules; engines unfrozen.** `manipulation-validation-check` (model + SPI +
    CEL backend, no format imports) and per-format plugins. READMEs per AGENTS.md from first commit; the
    module threat model states values flow into a closed, terminating, no-I/O expression engine and that
    attacker-controlled input can at worst fail the record (permanently) or consume CPU proportional to the
    tree. `spi-compatibility.adoc` records "no SPI change".

## Architecture and decisions

- **Modules and dependency direction.**
  - `manipulation-validation-check` (internal): `CheckValue` model + `CheckContext` (locator, position token,
    `value`, `this`) + `CheckOutcome` (sealed: `Pass` / `Fail(staticDetail)`) + the `Check` SPI + the CEL
    backend (`CelCheck`) + problem assembly (entry × locator × static message → `ValidationProblem`).
    Depends on `manipulation-path-core` (locator type for context), the cel artifacts, and the JDK. **Never**
    imports a format. Contains the 4 KiB source cap, RE2 enforcement, compile-time type checking.
  - `manipulation-avro-validate` / `manipulation-protobuf-validate` (plugins): registry plumbing mirroring
    `SchemaRegistryValidate` (framing require → `schemaForIdAsync`, fetch-coalesced, poison-cached per
    `(schemaId, flavor)`), parse via the format module, walk via the binding, per-entry conversion, run checks,
    assemble problems. Conversion (`CheckValues`) lives **in the plugin module**, format-tested to death.
    Plugins never see registry content beyond the compiled artifact (posture, as for #31).
- **Compilation flow.** Plugin init: bind config, compile *nothing* expression-wise (no schema yet). First
  artifact for a `(schemaId, flavor)`: walk all candidate positions for each entry (schema-enumerable,
  Decision 6), compile the predicate per position-type signature with `value`/`this` typed accordingly, cache
  on the artifact (poison cache applies to compile failures too). Per record: walk matches (existing binding),
  convert, evaluate cached program, collect. **Per-record cost: no compilation, no parsing of expressions.**
- **Problem assembly.** One `ValidationProblem` per failing entry: `code` = entry's `code` (optional, default
  `domain-validation`), `locator` = `Match.locator()` (bounded 256, escaped), `message` = entry's static
  `message` (escaped, bounded 512). Problems list capped at 10 (schema-conformance convention).
- **Presence model.** Present-positions only (Avro: parsed tree; Protobuf: `getAllFields` + repeated/map
  elements + explicit-optional defaults) — an absent position cannot be checked (it is not there); `onNoMatch`
  applies. An explicit `null`/default *present on the wire* **is** checked (it is on the wire).
- **Limits.** 1024 walk depth (core guard); 4 KiB expression source; ≤10 problems per member; `validations`
  list non-empty at config; no cap on entries (config budget is the Proxy User's) but a compile-time warning
  past ~100 entries is cheap and useful.
- **Performance.** Parse dominates (shared with any other consumer of the artifact; #14/#39 address it). The
  walk is O(nodes) per entry; `..name` entries are O(nodes) each — heavy configs are the user's CPU, bounded by
  the tree ceiling. Conversion allocates per *matched* position only. CEL evaluation is microseconds; RE2 is
  linear; there is no I/O anywhere. Add a domain-validation scenario to the #40 benchmark harness. Numbers are
  measured, not asserted.
- **Threat model (module README, from the first commit).** Trusted: the Proxy User's config, the classpath,
  the proxy. Untrusted: record bytes. Values flow only into a closed expression engine (no I/O, no reflection,
  no mutation, terminating, RE2). A hostile producer can force permanent record failure (fail-closed — the
  point) or burn CPU proportional to tree size against a fixed parse budget. Static messages + bounded locators
  keep failure output free of payload content. Poison-cached compilation bounds first-use cost per artifact.

## Plugin behaviour (both formats; see format plans for conversion matrices)

Payload-scope step, nested in `ApplyTo` (`recordMember: recordKey|recordValue`). Mirrors
`SchemaRegistryValidate` minus the validate-only extras:

- `Payload.Null` ⇒ **reference-identical pass** (tombstones transit; the presence-model default).
- `Payload.Empty` ⇒ fail closed.
- `Present` ⇒ framing `require` → `client.schemaForIdAsync(id)` (coalesced, poison-cached per
  `(schemaId, flavor)`, executor-isolated, compile-at-fetch including these checks) → parse → for each entry,
  walk matches → convert → evaluate → collect → **no failure ⇒ member returned reference-identical**; any
  failure ⇒ **permanent** failure (`SchemaConformanceException` carrying problems) ⇒ member never forwarded,
  never partially processed, framing/membership untouched.
- Frame absent ⇒ permanent; registry 5xx/unreachable ⇒ temporary; non-conformant ⇒ permanent (unchanged
  behaviour; conformance is the previous step's job).
- `validations` apply in configured order; all entries run (collect-all, not fail-fast — the Problems channel
  carries many).
- Config v1: `service` (required, registry named service), `treeType` (optional pin), format parse limits
  (optional), `validations` (required, non-empty list of `{path, check, message, code?, onNoMatch?}`).
  Step-level `compilerDefaults` are deliberately not in v1.

## Owner sign-off points (recommended defaults in parentheses; confirm before task 1)

1. Message policy — (A) predicate + static message [recommended], vs (B) message-returning CEL with an amended
   `con-errors-and-failure-semantics.adoc`. ⚑
2. `SchemaConformanceException` reuse for domain-validation failures [recommended] vs a sibling exception. ⚑
3. `onNoMatch: fail` default [recommended] vs `pass` + metric vs required-per-entry. ⚑
4. CEL admission (`dev.cel:cel` in `manipulation-validation-check` only) [recommended] vs Java-backend-first. ⚑
5. Build order — land `manipulation-path-core` + validation before the masking plugins consume them [recommended
   sequence: path-core → Avro binding (validation can land against it before `AvroMask` needs it) → validation →
   masking] vs masking first. ⚑
6. `#42` field-number segments — family-wide ADR candidate (with the protobuf plan), not this plan's. ⚑
7. Registered CEL function packs (e.g. libphonenumber) — in v1 recon scope or strictly demand-gated
   [recommended: demand-gated]. ⚑
8. JSON — confirm demand-gated deferral (`2026-12-domain-validation-json.md`); not in this plan's sequence. ⚑

## Task breakdown (one PR each)

1. **`manipulation-validation-check`** — module + parent pom + README (internal; threat model): `CheckValue`
   model, `CheckContext`/`CheckOutcome`, `Check` SPI, CEL backend (compile-at-artifact with per
   position-type-signature checking, `this`/`value` environment, RE2, 4 KiB cap), problem assembly, policy
   enforcement (static message cannot be influenced by the expression — tested). Unit tests: model semantics,
   compile matrix (typed/untyped positions, union/oneof branches, `this` binding), RE2 presence, source cap,
   problem bounds, deterministic ordering of problems (config order), zero-candidate-position poisoning logic.
2. **Avro** — see `2026-12-domain-validation-avro.md`.
3. **Protobuf** — see `2026-12-domain-validation-protobuf.md`.
4. **IT + docs + ADR** — `DomainValidateIT` (produce-side: valid record passes, invalid fails `INVALID_RECORD`
   with locator + static message; unrelated member untouched; no-match default and `pass` opt-out);
   proxy-user-reference entries (`AvroDomainValidate`, `ProtobufDomainValidate`); developer-guide section
   (ordering rule; "write a mask, not a fix-up"); docs note for failure-message rule (option A wording);
   ADR for the domain-validation layer (message policy decision; exceptions reuse; onNoMatch; CEL admission);
   `spi-compatibility.adoc` "no SPI change"; final sweep; delete the three plans in the closing PR.

## Acceptance criteria

- A record passing all checks is **reference-identical** out (asserted). A record failing any entry fails
  permanently; `recordErrors`/logs carry code + locator + static message — **never payload values** (asserted
  with hostile values designed to break naïve interpolation).
- A zero-candidate path against a live schema poisons the artifact: first record fails permanently naming entry
  + schema id; later records under the same id fail identically; a *different* artifact is unaffected.
- A path that exists in the schema but matches nothing in *this* record fails (default) / passes with metric
  (opt-out) — both asserted.
- Checks compile at artifact-build time only: zero cel compilation on the per-record path (asserted with a
  counting check harness); typed-compile failure messages name the entry and the schema id, never a value.
- Decimal `19.99` vs check `value == 19.99` is documented as double-approximate; integer-typed positions are
  exact; uint64 > `Long.MAX_VALUE` checks correctly in CEL (`uint`).
- `value` and `this` bind correctly for nested/deep-scan/union/oneof positions; `this` whole-document access
  checks ("end ≥ start") pass/fail correctly.
- Ordering doc note lands; example configs show conformance → domain → mask ordering.

## Open questions (deliberately deferred, not silently decided)

- Message-policy option B (message-returning CEL) — rejected as default; additive later only with an explicit
  policy amendment, never silently.
- Custom CEL function packs (libphonenumber-grade phone validation, IBAN/Luhn if demanded) — typed,
  registered, compile-time-checked; demand-gated; first pack needs an owner-approved dependency decision.
- Exact decimal predicates (`decimal_eq`, `decimal_cmp`) — or a Java backend — for scale-sensitive business
  rules; demand-gated.
- Observe-only mode (metric + pass) and violation-counting aggregation beyond the log line — demand-gated.
- `onNoMatch` for masking entries (same silent-absence hazard in `AvroMask`/`ProtobufMask` configs) — decide
  there or in a shared note; not decided in this plan.
- Whether schema-conformance and domain validation should ever merge into one plugin with two rule lists —
  rejected for now (different failure semantics, different owners of the rules); revisit with user evidence.
- Proto3 implicit-presence positions (not on the wire) are uncheckable by definition; explicit-presence opt-ins
  *are* checked — documented; editions `EXPLICIT` behaviour re-verified in the protobuf plan's matrices.
- Duplicate map keys along a locator path — convert last-wins for check purposes (as readers do), documented;
  flagged, not enforced (mirrors masking/protovalidate).
