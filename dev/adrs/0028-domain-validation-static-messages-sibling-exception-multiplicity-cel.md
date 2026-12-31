# 0028. Domain validation: static messages, a sibling exception, explicit multiplicity, CEL admission

Status: Accepted
Date: 2026-12-29
Origin: `dev/plans/2026-12-domain-validation.md` (umbrella), with the JSON/Avro companion plans; owner
rulings of 2026-12-21 and 2026-12-23 (as recorded there). The entry grammar and the schema-driven
exhaustiveness are ADR 0026; the selector is ADR 0024; the walk is ADR 0025; the deframed head is
ADR 0027. This ADR records the four decisions the plans assigned to a closing ADR: the message policy,
the failure type, the multiplicity semantics and CEL's admission.

## Context

Schema conformance (`SchemaRegistryValidate`) answers "does this payload match its schema" — a producer
contract. Business-domain rules ("this postcode is GB-shaped", "at most six phone numbers", "end ≥ start") are
an operator's constraint, checked on data already vetted for shape. The domain-validation family — a shared
check engine (`manipulation-validation-check`), per-format bindings (`manipulation-avro-path`,
`manipulation-json-path`, and later `manipulation-protobuf-path`) and the plugins (`AvroDomainValidation`,
`JsonDomainValidation`, and later `ProtobufDomainValidate`) — needed its load-bearing decisions recorded
outside the plans that introduced it.

## Decision

1. **Message policy — option A: predicate + static message.** A check is a boolean CEL predicate; its failure
   message is the sub-check's configured static `message`, verbatim. The expression cannot contribute a
   single character to the message, so the no-payload-content-in-failure-messages rule holds *mechanically*,
   not by author discipline. The entry-level `code` is a machine token for logs/`recordErrors`, never a
   metrics label. Message policy option B (a message-returning expression) was rejected as the default: it
   embeds attacker-controlled bytes in failure output and can only be held by convention. The SPI is shaped
   so B can be added later without a wire break — `CheckOutcome` is a sealed `Pass | Fail(staticDetail)`,
   not a bare boolean — but it ships only with an explicit policy amendment, never silently. (Owner ruling,
   2026-12-21; structural defence in ADR 0026.)
2. **A sibling exception, not a reused one.** `ValidationException` (`spi.error`) extends
   `PermanentTransformException` as a sibling of `SchemaConformanceException`, carrying a capped,
   defensive-copied, non-empty `List<ValidationProblem>` with the same contract as its sibling
   (`ParseOptions.MAX_PROBLEMS` cap, bounded joined message, "emit only from a step that maps problems to a
   failure"). `ValidationProblem` is reused unchanged. The distinction is semantic and operational:
   conformance = payload fails its schema (a producer fault); domain validation = a payload that conforms,
   violating an operator-authored constraint. Logs, `recordErrors` and metrics must not collapse them into
   one "validation failed" label. The two exceptions are never merged; revisit only with user evidence.
   Additive SPI addition, recorded in `docs/spi-compatibility.adoc`; `SchemaConformanceException`'s Javadoc
   cross-references its sibling. Absorption and the `INVALID_RECORD` mapping are identical on both paths.
   (Owner ruling, 2026-12-21.)
3. **Multiplicity is explicit and entry-level: `minMatches` (required) and `maxMatches` (optional).** Every
   entry declares the cardinality of its match set, counted per member, per entry, at walk time (zero cost —
   the walk enumerates matches anyway), over all positions the path selects, whatever branch produced them.
   `minMatches: 1` = required; `0` = when-present; `N` = at least N. `maxMatches: N` = at most N; omit =
   unbounded; `maxMatches: 0` = absence asserted. `minMatches` has no default — an entry without it fails
   configuration binding at startup (fail-closed outcome of forgetting, in place of an `onNoMatch: pass|fail`
   flag, which is withdrawn; the `unmatched` metric idea is dropped with it). Cardinality and predicates
   evaluate independently and both report (collect-all, ≤10 problems); at most one cardinality problem per
   entry; cardinality failures carry the entry's `code`, the first sub-check's static message (convention —
   no sub-check *ran* on a min failure) and locator `""` (the document as a whole). When min fails there is
   nothing for the predicates to run on (no double-report); when max fails every matched element is still
   checked. The worked idioms — `$.phones[*]` `maxMatches: 6`, `$.spouses[*]` `maxMatches: 1`, `$.jobs[*]`
   `minMatches: 1`, absence assertions — are documented in the developer guide, not in code.
   Zero-candidate poisoning (ADR 0024/0026) is orthogonal and unchanged: it fires when *no* record under the
   schema could ever match, whatever `minMatches` says. (Semantics pinned 2026-12-23; cardinality failures'
   message convention refined there.)
4. **CEL is the only expression engine; admission is pinned and bounded.** `dev.cel:cel` (pinned to the
   0.11.x line) is a dependency of `manipulation-validation-check` only — never of the plugins, never of the
   bindings. Checks compile **at artifact-build time** on the schema-typed formats (per candidate
   position-type signature admitted by the schema; poison-cached per `(schemaId, flavor)`) and **at plugin
   initialization** on JSON (untyped environment; type errors the checker can prove — syntax, arity, unknown
   functions, misspelled `value`/`this` — fail startup naming the entry index). The record path performs no
   compilation. Regular expressions are RE2-backed (linear, no ReDoS); evaluation terminates structurally
   (no recursion; comprehensions bounded by the real collection sizes; the 1024 walk depth cap bounds the
   walk); there is no I/O anywhere in a check; expression source is capped at 4 KiB per sub-check.
   cel-java has **no evaluation cost budget** (cel-go has one) — safety rests on RE2 + structural
   termination + the source cap, and that trade-off is recorded here deliberately. There is no free-form
   Java backend in v1; the `Check` SPI admits one, but it ships only against a named requirement, as its
   own plugin. Library-backed checks (libphonenumber-grade, IBAN/Luhn) arrive, if ever, as registered,
   typed, compile-time-checked CEL function packs — demand-gated, and the first pack needs an owner-approved
   dependency decision. (Owner rulings, 2026-12-21/2026-12-23; `kind:` is the closed CEL-name vocabulary —
   ADR 0026 §Decision.2.)

## Consequences

- Problems are data everywhere: `ValidationProblem` bounds/escaping unchanged; ≤10 problems per member;
  cardinality problems emitted first (configuration order preserved within each class); locators are RFC 6901
  (property names only) and are the accepted residual; `code` is never a metrics label.
- Business-rule violations and conformance failures are distinguishable by type on every path — the two
  exceptions surface identically to the pipeline (`INVALID_RECORD`, `recordErrors`) but never to the
  operator's log analysis as one class of event.
- `decimal` positions bind to CEL `double` — exact for `|v| < 2^53`; bounds and formats are safe,
  exact-equality on decimals is meaningless; exact decimal predicates are a demand-gated custom-function
  follow-up. Nothing narrows silently: `float→double`, `int64→CEL int` are lossless; `Uint` (protobuf)
  maps to CEL `uint` (exact to 2^64-1).
- JSON is the deliberate asymmetry: no position typing ⇒ `kind:` is a runtime node-class filter (fail-open),
  no artifact-build exhaustiveness, and `minMatches: 1` is the only hard presence guard
  (ADR 0026 §Decision.8). Schema drift on the typed formats can poison a previously-valid artifact until the
  config covers the new branch (ADR 0026 §Decision.7) — documented operationally, not softened.
- Ordering (deframe → conformance → domain validation → masking/encryption) is the Proxy User's to compose;
  the steps cannot enforce it. The developer guide states it; example configs show it.
- The `{plugin, outcome}` metric cardinality rule for this family is recorded, but no per-plugin meter is
  implemented yet — the plugins rely on the filter's standard failure accounting; whether a `{plugin,
  outcome}` meter is added is an open question for the family, not settled here.

## Rejected alternatives

- **Message policy option B** (message-returning expression) — rejected: embeds attacker-controlled bytes in
  `recordErrors`/logs, holdable only by convention (Decision 1).
- **Reusing `SchemaConformanceException` for business-rule violations** — rejected by the owner: collapse of
  two semantically distinct causes; operators could not distinguish "producer broke the contract" from
  "deployer constraint enforced" in logs (Decision 2).
- **`onNoMatch: pass|fail` flag** (and an `unmatched` metric) — rejected: one explicit multiplicity contract
  covers it; forgetting fails at startup, fail-closed (Decision 3). The flag and its metric are withdrawn.
- **Free-form Java check backend / scripting** — rejected: no I/O, no sandbox to audit; CEL plus
  (demand-gated) registered function packs cover the realistic cases (Decision 4).
- **cel-java's absence of a cost budget worked around with a wall-clock deadline** — rejected for v1: a
  deadline check on the record path is a new failure mode and a second policy surface; RE2 + structural
  termination + the 4 KiB cap are the recorded safety story (Decision 4).
- **Warning-not-error exhaustiveness for Avro/Protobuf** — rejected: strict-always, including schema drift
  (ADR 0026 §Decision.7); JSON keeps the degraded form deliberately.

## Notes

- The flat `{path, check, message}` entry shape (implemented in c849d8a) is superseded by the
  kind-discriminated nested form (ADR 0026); this ADR assumes ADR 0026 throughout.
- `minMatches`/`maxMatches` for masking entries (`AvroRedaction`/`ProtobufMask` fail when a selection matches
  unexpectedly many — or zero — positions) is a demand-gated follow-up, not decided here.
- Observe-only mode (count, pass) — demand-gated; problems-are-data makes it one flag.
