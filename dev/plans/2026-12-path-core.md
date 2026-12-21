# Plan — `manipulation-path-core`: the shared selection library

**Status:** proposed 2026-12-21. Factored out of `2026-12-protobuf-masking.md` (which had it as "task 0") and
`2026-12-avro-masking.md` (which predated the split). Those plans and `2026-12-field-encryption.md` and the
domain-validation plans reference this one; where they and this plan ever disagree about the core, this plan
wins until the ADRs are filed from it.

**Goal.** A single, internal, format-agnostic library providing *path selection* — a compiled selector grammar,
an RFC 6901 locator, and the `Match` API — that every path-based feature in this repository consumes, so the
grammar, the locator and the depth cap are specified, tested and owned in exactly one place. Format-specific
knowledge (the schema-context walk) stays in per-format *bindings*; everything about *selecting positions* and
*naming them* lives here. This module is a first-class citizen: four features (Avro masking, Protobuf masking,
field-level encryption, domain validation) and one follow-up (#38) already depend on its shape.

**Non-goals.**

- No format imports of any kind — no Avro, no protobuf, no Jackson. The compiler consumes `String`; the walk
  (which knows the tree) is the binding's.
- No registry, Kafka, or plugin dependencies. No `ServiceFactory`, no `PayloadTransform`. A plain library.
- No tree walking in the core. Bindings own the walk; the core owns the grammar, the locator and the contract.
- No regex anywhere (selection is structural; termination is structural). #35 does not apply.
- No predicates/filters in the grammar (`where:` is a binding/plugin-level seam, below). No slices, unions,
  functions, scripts. See the ADRs.
- Not SPI-policy covered and never will be in its 0.x life: internal module, free to change with the plans that
  consume it. READMEs per AGENTS.md from the first commit.

## Settled decisions (pre-plan thrash, 2026-12-21)

1. **Selection engine: our own grammar**, an RFC 9535-flavoured **static subset**. Rejected, with reasons (these
   were thrashed once already and are recorded here because the ADRs restate them):
   - **CEL** — the ideal predicate layer, but it has no address-of/location model: it sits *behind* a walk,
     yields values, never slots, and removes none of the work. It adds ANTLR + protobuf + Guava + RE2/J for the
     selector alone. It remains the named candidate for the `where:` predicate seam (demand-gated).
   - **Jayway JsonPath** — legacy non-9535 dialect, `GenericRecord` needs a custom `JsonProvider` shim, emits
     Jayway-syntax paths not RFC 6901, known-vulnerability listings.
   - **JMESPath / JSONata** — read-only, values-not-locations; heavy; JsonNode-only.
   - **RFC 6901 alone** — a locator format, too weak as a selector (no wildcards, no deep scan).
   - **Script engines** — sandboxing is not ours to own.
2. **One grammar, superset of RFC 6901.** Selector grammar is a superset of the locator's data model: the
   `""` root, `.name` / `['name']` segments, `[n]` indices. The "standard locator syntax for Avro/Protobuf"
   semi-constraint is satisfied exactly, and "selector ⊇ locator" keeps **one parser for both directions** —
   paths go in as configuration, locators come out as reporting, and RFC 6901 strings parse as selectors.
   Property test: parse → re-emit round-trips.
3. **Locator: RFC 6901 JSON Pointer**, kept **unbounded** inside the core (bounded only at the
   `ValidationProblem` boundary, 256, with `…`) so the field-encryption header can carry full locators. `""` =
   root; `~0`/`~1` escaping for `~`/`/`; decimal indices (no leading zeros, no negatives — rejected at compile).
   Records → field name; map keys → escaped key; array/repeated items → index; unions and oneofs contribute no
   segment (the tree carries no wrapper). Segment escaping in the compiler is the *same code* as locator building;
   locators carry property/key names only, raw control characters pass through — escaping is the sink's job.
   Unambiguous only where map keys are unique along the path (duplicates match **all** such entries);
   documented, not enforced (protovalidate precedent: documented-not-enforced key discrimination).
4. **Match is format-typed, core stays format-free.** The core defines a single `Match` interface; accessors
   are `Object`-typed (`value()`, `position()`) because position types vary per position and formats cannot be
   imported. The *contract* is documented here and pinned per binding by that binding's Javadoc (Avro:
   `position()` → `Schema`; Protobuf: `position()` → `FieldDescriptor`). Consumers that know their binding
   downcast against it. A generic `Match<V, P>` was considered and rejected: it types nothing statically at the
   call sites that matter (position types vary per position) and couples the core to generics noise for no
   safety. (This is the one API-shape judgement call in the core; it is called out in the module ADR.)
5. **The depth cap is 1024**, enforced by the binding's walk (the core exports the constant and a guard helper,
   so every binding caps identically). Termination is structural — the walk is over a finite tree with no
   expression language; nothing to ReDoS, nothing to loop on. Protobuf additionally relies on the wire parser's
   nesting cap (100) before the walk ever runs.
6. **The predicate seam is internal from day one.** The core exposes `PositionPredicate` (functional interface,
   package-private factory, consulted before a `Match` is delivered — "accept this candidate position?"). It is
   never public API, never null in v1, and its only known future consumer is the demand-gated `where:` CEL
   predicate. Masking, encryption and validation all inherit the seam for free; none of them implements a
   predicate in v1.
7. **`#number` segments are reserved and rejected at compile time in this version.** Protobuf's stable field
   identity is the field number; the reservation keeps every `#`-spelling unambiguous and un-claimable today,
   and leaves the door open for a single, family-wide decision *if ever demanded* — see Open questions
   (ruling 2026-12-21: names only for v1; `name#42` assertion recorded as the named follow-up, to be adopted
   only on proven need).
8. **Compile errors throw at startup; plugins wrap them** in `PluginConfigurationException` naming the entry
   index. The compiler never reads files, never touches the network, and never allocates per call beyond the
   compiled program (thread-safe, shared).
9. **Path = address; expression = logic.** Selection never computes values. Any generalisation that returns a
   computed value (functions, projections, arithmetic) is rejected for the selector, permanently. Logic belongs
   in the check expression layer (domain validation), where CEL or a Java plugin lives.

## Selector grammar (the one table; RFC 9535 subset)

| Token | Meaning |
|---|---|
| `$` | root; must be first |
| `.name` | record field / map key (raw string) |
| `['name']` | same, bracket-quoted (single quotes; `\'` and `\\` escapes) |
| `*` | wildcard wherever a selector is expected — all field values / map values / array items |
| `..name`, `..*` | deep scan — apply the segment at every depth |
| `[n]` | array/repeated index; non-negative; negative rejected at compile (JsonRemoveProperties precedent) |
| `#n` | **reserved**; rejected at compile in this version (protobuf field-number identity — see Open questions) |

Whitespace insignificant. RFC 6901 strings parse as selectors (superset property). Exclusions, documented:
filters, slices, `[a,b]` unions, scripts, computed projections. Locators for matches are RFC 6901 with `~0`/`~1`
escaping and decimal indices; selector segments and locator segments share one vocabulary.

## The `Match` API (core's contract; binding pins the types)

```java
public interface Match {
    /** RFC 6901 locator of the matched position; unbounded; control characters raw. */
    String locator();
    /** Format tree node at the position. Binding-pinned: Avro → CharSequence/Utf8 for strings, …; Protobuf → String, Integer, ByteString, DynamicMessage, … */
    Object value();
    /** Format position type. Binding-pinned: Avro → Schema (position schema); Protobuf → FieldDescriptor. */
    Object position();
    /** Replace the value at the position. Binding-defined semantics; validation never calls it. */
    void replace(Object newValue);
}
```

`forEachMatch(root, positionContext, handler)` is **the binding's** API (it needs the format context); the core
defines `Match` and the predicate seam only. Depth cap and termination are enforced by bindings via the
core-provided constant/guard.

## Architecture and decisions

- **Module split and dependency direction.** `manipulation-path-core` ← `manipulation-avro-path`,
  `manipulation-protobuf-path` (and any future binding) ← the masking/encryption/validation plugins. The core
  depends on nothing but the JDK (+ JSpecify or equivalent nullness annotations to match the repo's
  `package-info.java` convention). The core never depends on a format; a binding never re-implements the
  grammar. Consumers that need positions without mutation (domain validation) simply never call `replace`.
- **Package layout.** `…manipulation.path.core` — compiled program types (`PathProgram`, segment IR), the
  compiler, `Match`, `Locator` (build/escape/parse), `PositionPredicate` (internal), `DepthGuard`.
- **Internal module.** Not SPI-policy covered; unfrozen; may change with its consumers. A README per AGENTS.md
  from the first commit (internal API; threat model: trusted plugins, untrusted record bytes; the selector
  grammar has no injection surface — it is data-driven and terminating).
- **Reuse by `manipulation-format-avro-generic` for #38** (AvroSchemaParser emitting RFC 6901 locators instead
  of `/`) is a first-class consumer of this plan; the locator builder must be public-in-module for that.
- **Duplication accepted:** locator escaping rules exist here and *nowhere else*; if `ValidationProblem`'s
  escaping and the core's ever diverge, the sink escapes (per Decision 3), so no code is shared, only the
  documented rules.
- **Performance envelope.** Compile once per configured path (startup); the walk is O(nodes) per entry with the
  depth cap; deep-scan (`..`) is O(nodes) with no allocation on the no-match path. No caching across records
  belongs in the core (caches live at the registry-artifact boundary). Pathological configs (thousands of `..`
  entries × huge trees) are the Proxy User's CPU; compile-time size caps on the *entry list* belong to the
  plugin plans, not the core.
- **No `ServiceFactory`, no ordering.** The core is a library; there is no discovery step.

## ADRs to file (content settled here; numbers assigned at filing time, after ADR 0023/0024)

1. **ADR: path selection is an RFC 9535-flavoured static subset with RFC 6901 locators.** Records the rejected
   alternatives (CEL, Jayway, JMESPath, JSONata, RFC 6901 alone, scripts) with the reasons in Decision 1; the
   "path = address, expression = logic" rule; the superset-of-RFC 6901 property and single parser; the
   termination-is-structural argument; the `#number` reservation. (Subsumes the "ADR for the path/locator
   decision" previously slated for the masking plans' closing PRs.)
2. **ADR: `manipulation-path-core` is an internal shared library with per-format bindings.** Records the module
   split and dependency direction (Decision 2/4/6/9 architecture above), the format-typed `Match` judgement call,
   the internal/not-SPI-policy-covered status, and the binding contract (`forEachMatch` lives in the binding;
   depth cap via the core guard). Notes reuse by #38, field-encryption and domain validation as the consumers
   that justify the split.

Not filed here: the field-number follow-up (declined for this version of the family — see Open questions,
2026-12-21 ruling) and protobuf typed subscripts
(protobuf plan's binding decision, not a core decision).

## Task breakdown (one PR each)

1. **Module skeleton + grammar + locator + Match** — `manipulation-path-core` module + parent pom + README
   (internal API; threat model); grammar/compiler (table-driven tests: compile errors, escapes, deep scan,
   wildcard, `[n]` bounds, `#` rejection, whitespace); locator build/escape/parse + the empty-root case; RFC
   6901 ↔ selector round-trip property test; `Match` + internal `PositionPredicate` + `DepthGuard` (1024);
   unit tests only — no ITs.
2. **ADRs + docs sweep** — file ADR (1) and ADR (2) from this plan's text; `docs/spi-compatibility.adoc` records
   "no SPI change, new internal module"; developer guide gains one short section (what the selector is for, the
   path=/=address rule) so plugin authors meet it before the masking plugins use it; final sweep; delete this
   plan in the closing PR.

## Acceptance criteria

- `$.card.number`, `$..cvv`, `$.a[*].b`, `$` compile; `$.a[-1]`, `$.a[01]`, `#42`, unterminated quotes, trailing
  garbage, empty selector → compile failure naming offset/reason.
- Parse → re-emit round-trips for any RFC 6901 pointer accepted as a selector (property test over generated
  pointers incl. `~`, `/`, unicode, empty segments).
- Locator for a root match is `""`; for a map key containing `/` and `~` it escapes as `~1`/`~0`.
- Depth guard trips at 1024 nested container descent; walk terminates structurally on hostile-shaped (but
  well-formed) trees.
- The compiled program is thread-safe; no shared mutable state across records.
- `Match` compiles against no format types (verified by the module depending on nothing but the JDK); both
  bindings and #38 consume it unmodified.
- READMEs present (module + parent pom link integrity); ADRs filed; plans that depend on this one reference it.

## Open questions (deliberately deferred, not silently decided)

- **Field-number segments — ruled 2026-12-21: names only for this version of the family.** Bare `#42` as an
  addressing mode is rejected for now: it reads as archaeology, matches field 42 in *every* message under `..`
  (almost never intended), is protobuf-only, and fails invisibly under number-repurposing — while name-based
  selectors are caught loudly at artifact-build time (zero candidates poisons the artifact; see the domain
  validation plan, Decision 6) or by `minMatches: 1` per record. The genuine gap in name-based selection is
  **tombstone-and-recreate** (a field is deleted and re-added with the same name and a new number — the
  spec-endorsed evolution path): the selector silently re-targets the *different* field. The recorded
  follow-up, to be adopted **only on proven need** (an observed incident or a named operator requirement —
  never speculatively):
  - `name#42` — an **assertion modifier on a name segment**, not an addressing mode: match the field named
    `name` only if its number is 42; checked statically at artifact-build (the descriptor resolves every name
    segment to (field, number)); poisoning failure semantics identical to zero-candidate detection; zero
    per-record cost. Rooted segments first; `..name#42` semantics deliberately undecided until then (deep scan
    across heterogeneous messages makes per-match assertion noisy).
  - `name#42#85` (multi-number disjunction — spelling TBD, comma-separated likely) — for a mixed-version
    fleet straddling a tombstone-recreate: the rule matches whichever wire-era number is present on the field,
    selecting the *same logical field* in both schema eras. Suggested by the owner, 2026-12-21. This is the
    strongest form of the idea and is still demand-gated.
  Both are protobuf-only (Avro and JSON reject `#` outright) and add to the same reserved `#` grammar family —
  hence the reservation above. Avro's rename answer, if ever wanted, is `aliases:`-aware matching (one walker
  change; wire-correct; name-readable) — also an evidence-gated follow-up, not this version. When any of these
  are adopted, it lands as a family-wide decision recorded in an ADR, per the protobuf plan.
- **Typed subscripts** — protobuf's binding parses subscripts against the position's key/index type (stricter
  than RFC 9535). Core stays stringly; the binding may reject at *its* compile-adjacent step. Decided in the
  protobuf plan.
- **Deep-scan memoisation** per compiled program (shared across records) — a binding-level optimisation; only
  with benchmark evidence (cf. #40).
- **Selectors in headers-as-members** (`ApplyTo` targeting `headersWithKey`) — falls out of the bindings
  naturally; explicitly untested until a plan needs it.
- **Depth cap configurability** — fixed at 1024 in v1; open only with evidence from both masking ITs and
  domain-validation ITs.
- **Match-cardinality policy** (what a zero-match, or cardinality-mismatched, selector means for the
  enclosing step) — owned by the consuming plans (domain validation expresses this as `minMatches` /
  `maxMatches` per entry; masking keeps silent no-match identity). The core defines matching, never policy.
