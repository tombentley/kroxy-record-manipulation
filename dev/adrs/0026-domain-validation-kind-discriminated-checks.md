# 0026. Domain validation entries are kind-discriminated checks, with schema-driven exhaustiveness

Status: Accepted
Date: 2026-12-23
Origin: `dev/plans/2026-12-domain-validation.md` (entry grammar revised 2026-12-23, commit c849d8a
implemented the superseded flat shape)

## Context

The first-cut flat entry — `{path, check, message, code?, minMatches, maxMatches?}`, implemented in
`manipulation-validation-check` (commit c849d8a) — had two structural weaknesses:

1. **Type-predication was implicit.** "Only apply this rule to values of type T" was expressed by the
   artifact-build dropping candidate position signatures the predicate could not type-check against (the
   union/oneof rule). Silent and fail-open: if a schema evolution retyped a position, the entry simply
   stopped checking it and passed. The author could not distinguish "the rule did not apply" from "the rule
   passed". Worse, the boundary was unexpressable to the user — there was no config syntax for it at all.
2. **Cardinality across branches was genuinely ambiguous** (does a null branch count toward `minMatches`?),
   and no reading of the plans resolved it.

## Decision

1. **Nested `checks` entry grammar.** An entry carries: `path` (Tier-0 selector, ADR 0024 untouched),
   `code` (machine token, default `domain-validation`), `minMatches` (required integer ≥ 0 — no default),
   `maxMatches` (optional; omit = unbounded; `0` asserts absence), and `checks:` — a non-empty list of
   `{kind, check, message}`. Every sub-check has a `kind:` (required, no default — `any` must be spelled),
   a boolean CEL predicate `check:` and a static `message:`. The path is compiled once; the walk happens
   once per entry; all sub-checks dispatch off the same match set.
2. **`kind` is a closed vocabulary of CEL type names**: `bool`, `int`, `uint`, `double`, `string`, `bytes`,
   `timestamp`, `null`, `map`, `list` — the CEL spec's simple names plus map/list. Closed means closed:
   these names are CEL's, not ours, and cannot grow without a spec revision. `decimal` positions bind as
   `double` and `Date` as midnight-UTC `timestamp` (the documented approximation); `map`/`list` are
   unparameterised (no element-type discrimination); `duration` is deliberately absent (no `CheckValue`
   kind; Protobuf Durations convert to `{seconds, nanos}` maps). `kind:` may be a scalar or a list
   (`kind: [int, uint]`); YAML normalises to a set.
3. **Selector untouched.** Type discrimination lives in the entry, never in the path. ADR 0024 stands
   unamended; the Tier-0 grammar stays Tier-0.
4. **Multiplicity stays entry-level** and counts *all* positions the path selects, over all branches —
   whatever produced the match. `minMatches: 0` when-present; `minMatches: 1` required; `maxMatches: 0`
   asserts absence; `min ≤ max` enforced at binding. Per-branch ambiguity is eliminated by construction.
   Per-kind multiplicity (inner `minMatches`) is coherent but redundant; deferred, possibly additive later.
5. **Exhaustiveness at artifact build (Avro and Protobuf).** Schema-enumbered candidate position signatures
   for the path must be *covered* by the entry's sub-check kind sets: every candidate admits at least one
   sub-check. A candidate no sub-check admits, or a sub-check (`kind: null`) no candidate admits, is a
   configuration failure at artifact build — both failure classes reported in one complete pass. The only
   opt-out is an explicit `kind: any` sub-check (catch-all); bindings log a warning per artifact build that
   uses one. No flag; `kind: any` is the spelling of "I know this position is unconstrained".
6. **Disjoint kinds.** Within one entry, sub-check kind sets must be pairwise disjoint — an admitted
   candidate resolves to exactly one sub-check. Overlap is a binding-time configuration rejection.
7. **Strict always, including schema drift.** An artifact compiled for schema id N poisons at first use if
   the schema later gains a branch the entry does not cover — records under id N fail permanently until the
   config covers the new branch or says `any`. This mirrors registry consumers crashing at decode time on an
   unknown schema shape; fleets that use a registry already run schema-evolution processes, and the proxy is
   one more consumer of them. Accepted by the owner 2026-12-23. It amplifies rather than matches consumer
   parity: fail-closed stops *every* record under the new schema id, not merely undeployed instances —
   recorded as an operational caveat in the Proxy User reference, not a different design.
8. **JSON degrades deliberately (owner 2026-12-23).** JSON has no position typing, so there is no
   artifact-build exhaustiveness and no poisoning. `kind` is a runtime node-class filter: a matched node
   whose class no sub-check admits is skipped silently. A present-but-unexpectedly-typed position cannot
   fail the record in JSON mode; that is accepted as the irreducible cost of no schema. The zero-candidate
   warning idiom is reused as an exhaustiveness warning when a framed schema is in play — best-effort, never
   an error (open objects, `anyOf`, `patternProperties` defeat certainty). `minMatches: 1` remains the only
   hard presence guard. In untyped `dyn` mode a predicate can still fail closed on an engine error, but a
   `kind: string` entry skips non-string positions rather than failing — the difference is deliberate and
   documented.
9. **Presence semantics unchanged.** An absent position is no position and is never counted; an
   explicit-null position on the wire *is* a position. Present-but-null vs absent is expressible exactly:
   present-null matches `kind: null` (or `any`) and counts; absent matches nothing, and `minMatches` governs.
   Exhaustiveness forces the author to cover null whenever the schema admits it, replacing the flat design's
   silently-skipped null branch with an explicit statement.

Rejected alternatives:

- **Flat `kind:` on the entry.** A special case of the nested form; one grammar, not two.
- **Type predicates in the selector** (`$.cvv[?string]`). Breaks Tier-0 (ADR 0024); couples the grammar to
  three formats' type systems; permanently rejected.
- **A custom CEL function for discrimination** (`is_string(value) && value.matches(...)`). Both sides of
  `&&` must type-check at artifact build, so typed mode still cannot compile for the wrong-typed branch;
  untyped mode works but silently diverges JSON from Avro/Protobuf semantics. Rejected.
- **Warning-not-error exhaustiveness for schema-typed formats** (cf. the protobuf open-enum "warning"
  stance this decision supersedes). An entry that can never fire is exactly the config bug artifact-build
  checking exists to catch loudly. JSON keeps warning tier; Avro/Protobuf do not.
- **`kind` defaulting to everything** (absent = `any`). Rejected; `any` must be spelled.

## Consequences

- ADR 0024, `Match`, the grammar, RFC 6901 locators: untouched.
- Verbosity rises on wide unions; `kind` list-values and `any` absorb it. Accepted as the price of making
  type restriction explicit.
- Schema evolution can poison exhaustive entries at first artifact build after a schema-id bump (accepted;
  see Decision 7).
- `min/max` documentation becomes branch-agnostic and short: "counts the path's matches, whatever branch
  produced them."
- Protobuf open enums fold into the same rule: cover both materialisations with `kind: [string, int]`,
  separate sub-checks, or `any`. The dual-type compile-time warning idiom is withdrawn (see
  `2026-12-domain-validation-protobuf.md`); the Avro union null-branch wording is likewise superseded.
- The committed engine (c849d8a) implements the superseded flat shape; the nested shape landed with task 1b
  (the engine refactor, 2026-12-23) — format plugins may now be written against the revised shape.
- JSON entries are deliberately asymmetric with Avro/Protobuf (runtime filter, warning-tier exhaustiveness).
  The asymmetry is recorded here as deliberate, not forgotten.

## Amendment — 2026-12-23 (owner ruling): `any` is a fallback, not an overlap

Decision 6 read alone implies that a `kind: any` catch-all alongside specific sub-checks violates pairwise
disjointness. The owner ruled (2026-12-23) that the catch-all is the \*fallback\*: specific sub-checks win,
`any` takes the rest. Precisely:

- Specific (non-`any`) sub-check kind sets remain pairwise disjoint per entry; overlap is a binding-time
  rejection, unchanged.
- At most one catch-all sub-check per entry. A catch-all coexisting with specific sub-checks is legal.
- Routing per candidate: a specific admitted sub-check wins; the catch-all routes a candidate no specific
  sub-check admits. A candidate therefore still resolves to exactly one sub-check.
- A catch-all no candidate routes to (specifics cover the whole candidate set) is an *unreachable sub-check* —
  a configuration failure at artifact build, reported with the other failure classes in one pass, unchanged.
- A kind set containing `any` collapses to the catch-all (`kind: [int, any]` ≡ `kind: any`).
- Exhaustiveness is trivially satisfied by the catch-all; bindings still log the per-artifact-build warning
  (`CompiledValidation.usesAnyCatchAll()`).
