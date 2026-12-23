# 0024. Path selection is an RFC 9535-flavoured static subset; locators are RFC 6901

Status: Accepted
Date: 2026-12-23 (decided 2026-12-21, implemented 2026-12-23)
Origin: `dev/plans/2026-12-path-core.md` (deleted; see git history); factored out of
`dev/plans/2026-12-protobuf-masking.md` and `dev/plans/2026-12-avro-masking.md`

## Context

Four features in this project — Avro masking, Protobuf masking, field-level encryption and domain
validation — and the `manipulation-format-avro-generic` path-tracking locator reuse (#38) address positions
inside payload trees: "mask the card number", "encrypt the CVV", "check this property". Without one place that
owns *selecting positions* and *naming them*, the grammar, the locator and the depth cap would be specified
four times, drift, and be unreviewable. The requirements:

- selection must be configuration-facing (a Proxy User writes it), compiled once at startup, never per record;
- the locator that names a matched position must be stable, unambiguous (where keys are unique) and reusable
  as a selector, since locators go out as reporting and back in as configuration;
- the grammar must not grow an expression language — selection never computes values.

## Decision

1. **Our own grammar: an RFC 9535-flavoured static subset.** `$` is the root; `.name` / `['name']` selects a
   member; `[n]` an array/repeated item (non-negative; `[-1]`, `[01]`, `[+1]` rejected at compile); `*` any
   member/key/item wherever a selector is expected; `..name` / `..*` / `..['name']` deep scan; `#` is
   **reserved and rejected at compile time, everywhere** — no `#number` segment of any kind is claimable in
   this version family. Whitespace is insignificant. No filters, slices, `[a,b]` unions, scripts or computed
   projections — permanently (see 9).
2. **Rejected alternatives** (thrashed once already, recorded here so they are not relitigated):
   - **CEL** — the ideal predicate layer, but it has no address-of/location model: it sits behind a walk,
     yields values, never slots, and removes none of the work. It adds ANTLR + protobuf + Guava + RE2/J for
     the selector alone. Retained as the named candidate for the demand-gated `where:` predicate seam only.
   - **Jayway JsonPath** — legacy non-9535 dialect; `GenericRecord` needs a custom `JsonProvider` shim; emits
     Jayway-syntax paths, not RFC 6901; known-vulnerability listings.
   - **JMESPath / JSONata** — read-only, values-not-locations; heavy; JsonNode-only.
   - **RFC 6901 alone** — a locator format, too weak as a selector (no wildcards, no deep scan).
   - **Script engines** — sandboxing is not ours to own.
3. **One grammar, superset of the locator.** The selector is a superset of the locator's data model; paths go
   in as configuration and locators come out as reporting, and every RFC 6901 pointer is accepted by the
   compiler as a selector naming exactly the positions it names. Locator text is raw: whitespace significant,
   `~0`/`~1` escaping, and a **canonical decimal token is an index** — an all-digit token with a leading zero
   or an overflowing canonical decimal is a compile error, every other token a name. The empty string is not
   accepted as a selector (the root is spelled `$`); `""` is the root *locator* for a root match. Paths and
   locators round-trip: parse → emit → parse is a property test over generated pointers.
4. **Locator: RFC 6901 JSON Pointer, unbounded inside the core.** `""` = root; `~0`/`~1` escaping for `~`/`/`;
   decimal indices; control characters pass through raw — escaping is the sink's job (`ValidationProblem`
   bounds locators at 256 with `…`). Records contribute the field name, map keys the escaped key, array items
   the index; unions and oneofs contribute no segment. A locator is unambiguous only where map keys are unique
   along the path (duplicates match *all* such entries) — documented, not enforced. Segment escaping in the
   compiler is the same code as locator building.
5. **Termination is structural.** The walk is over a finite tree with no expression language; there is nothing
   to ReDoS and nothing to loop on. Protobuf additionally relies on the wire parser's nesting cap before the
   walk ever runs.
6. **The depth cap is 1024**, enforced by the binding's walk through the core-provided `DepthGuard` constant
   and guard, so every binding caps identically.
7. **Compile errors throw at startup** (`PathCompileException`, naming 0-based offset, reason and the source
   text); plugins wrap them in `PluginConfigurationException` naming the entry index. The compiler never reads
   files, never touches the network, allocates nothing per record beyond the shared program.
8. **The `#` reservation keeps every `#`-spelling unambiguous and un-claimable.** Protobuf's stable field
   identity is the field number; reserving `#` leaves the door open for one family-wide decision if ever
   demanded. Names only for this version (ruled 2026-12-21): bare `#42` reads as archaeology, matches field 42
   in *every* message under `..`, and fails invisibly under number repurposing — while name-based selectors
   fail loudly at artifact-build time (zero candidates poisons the artifact). The recorded follow-ups, both
   demand-gated on proven need (an observed incident or named operator requirement), never speculative:
   `name#42` as an *assertion modifier on a name segment* (checked statically at artifact-build; rooted
   segments first; `..name#42` semantics deliberately undecided until then) and `name#42#85`-style
   multi-number disjunction for tombstone-recreate fleets. Both are protobuf-only and land as a family-wide
   ADR when adopted. Avro's rename answer, if ever wanted, is `aliases:`-aware matching — likewise
   evidence-gated.
9. **Path = address; expression = logic.** Selection never computes values. Any generalisation that returns a
   computed value (functions, projections, arithmetic) is rejected for the selector, permanently. Logic belongs
   in the check-expression layer (domain validation) or in a plugin.

## Consequences

- One parser, one spec, one test suite own the grammar, the locator and the depth cap; the masking, encryption
  and validation plans cite this instead of restating them.
- RFC 6901 pointers in configuration "just work" — the standard locator spelling is accepted, including the
  pointers this project emits itself. The cost: `/a/01` is an error rather than the key `01` (use `$['01']`),
  and a literal `#` in a JSON key or Avro field cannot be selected in this version (documented, accepted).
- The compiled program (`PathProgram`) is immutable and thread-safe; compile once per configured path at
  startup; no caching across records (caches live at the registry-artifact boundary).
- Deep-scan memoisation is a binding-level optimisation, only with benchmark evidence.
- Match-cardinality policy (what zero or mismatched matches mean) is owned by the consuming plans, never the
  core: domain validation expresses it as `minMatches`/`maxMatches`; masking keeps silent no-match identity.
