# manipulation-avro-path

The Avro binding of `manipulation-path-core`: the schema-context walk over Avro generic trees, the RFC 6901
locator built from record field names, map keys and array indices, `Match` delivery with the position pinned
to the Avro `Schema` — and the schema-enumeration mode that decides, from the type graph alone, whether a
selector can ever select a position.

## What this module does

Interprets the compiled programs `manipulation-path-core` produces (`PathProgram`) against a generic Avro
datum walked together with its `Schema`: `.name`/`['name']` record-field and map-key selection, `[n]` array
index, `*` any field/element/entry, `..` descendant axis, `$` root. Avro's generic trees carry no per-node
type information, so the walk is schema-context driven at every step — field schemas by name/position, array
elements via the element schema, map values via the enclosing map's value schema, union branches resolved
with `GenericData.get().resolveUnion` (unions contribute no locator segment and no tree level). It depends on
`manipulation-path-core` and `org.apache.avro:avro` only: no registry, no framing, no encode — so
`manipulation-format-avro-generic` can adopt it for its path-tracking locator follow-up without taking on
registry dependencies. The schema-enumeration mode (`AvroSchemaEnumeration`) walks the *type graph* of a
compiled schema rather than a datum, answering whether a program has any candidate position at all — the
engine behind zero-candidate artifact poisoning.

## Public API

**Internal.** Not covered by the SPI-compatibility policy; unfrozen; may change in any release with the
plans that consume it. Nothing outside this repository should link against it. The public surface:
`AvroPathBinding` (the `forEachMatch` walk) and `AvroSchemaEnumeration` (the `hasCandidates` /
`candidateSchemas` type-graph walk). The implementation classes (`AvroMatch`, `AvroSlot`) are package-private; consumers program against
the core's `Match` interface with the binding-pinned types documented in the package Javadoc — `value()` is
the Avro generic datum value by reference (a record, list, map, `Utf8`, `ByteBuffer`, `GenericFixed`,
`EnumSymbol`, boxed primitive, `BigDecimal` where a decimal conversion applies, or **the Java `null`** for
the null value — Avro has no null wrapper node), `position()` is the slot's `Schema` (for a union-typed
slot, the union itself, never the resolved branch — masking coercion disjoins by branch from it),
`locator()` is RFC 6901. Javadoc is the contract; this README is the map. No Proxy User-facing identifier of
its own: it is consumed by the Avro masking plugin (follows in this plan) and, later, by
`manipulation-format-avro-generic` for its locator follow-up.

## Requirements

This module owns **no requirement IDs**. It is the Avro path binding the masking plan is specified against:
`dev/plans/2026-12-avro-masking.md` (task 1) cites it for the walk, the locator shape, the `Match` delivery
semantics and the schema-enumeration mode; the shared selector/locator/depth-cap contract lives in
`manipulation-path-core`, which owns those rules once for every format. The zero-candidate **poisoning
policy** (what a `hasCandidates == false` answer means — permanent artifact failure naming entry and schema
id) is the consuming plugin's, never this module's; do not mint IDs for walk or enumeration behaviour here —
the owning plans cite the module instead.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (first- and third-party,
anywhere on it — the Proxy User owns the classpath, and that is the project's accepted top-level risk). A
plugin is free to call this binding with any tree, schema and program, to the same extent it is free to do
anything else in-process.

**Untrusted:** Kafka clients, the schema registry, and record bytes — attacker-controllable input. The walk
sees them as a parsed datum tree plus its registry-served compiled schema; the enumeration mode sees only
the schema. Both assume the datum conforms to the schema (the registry-artifact parse guarantees it in the
plugin flow); the walk on a non-conforming tree is unspecified — it may skip positions or throw.

There is no sandboxing of plugins and no trust boundary between this binding and its caller. Selection is
structural — no regex, no expression language, nothing to inject — and terminates over finite trees; the
enumeration terminates over the finite type graph via an identity visited set, so recursive schemas cannot
loop it. Record bytes cannot reach the compiler at all: compilation is a startup step.

| Threat | Mitigation |
|---|---|
| Deep nesting in record bytes (walk stack exhaustion) | `DepthGuard.MAX_DEPTH` (1024) enforced at every child expansion via `DepthGuard.check`, identically to every binding |
| Deeply recursive / hostile registry-served schema in the enumeration | Identity-keyed visited set — the type graph is finite even under recursion; schema size is bounded upstream by the registry compile the artifact already ran |
| Pathological selector config (huge trees × deep-scan entries) | No mitigation here — O(nodes) per entry, depth-capped; entry-list caps are the consuming plugin plans' concern (documented, accepted) |
| Locator content injection (control characters land in logs/problem reports) | The locator is unbounded and raw by contract, escaped only per RFC 6901 — escaping/truncation at the sink is the renderer's job (`ValidationProblem` bounds locators at 256 with `…`) |
| `Match.replace` writing a hostile or non-conforming value into a slot | Binding-defined splice: any value, `null` included, is written in place and never validated — conformance is the caller's; the re-encode downstream of the walk fails closed (documented) |
| Retained `Match` objects pinning trees | No mitigation — matches hold their tree by reference; callers must not retain matches past their usefulness (documented in Javadoc) |

## Architecture and decisions

- **`manipulation-path-core` ← `manipulation-avro-path` ← Avro plugins.** The core never imports a format;
  this binding never re-implements the grammar — it consumes `PathProgram.segments()`, the locator and the
  depth guard, and owns only the walk, the `Match` implementation and the slot model for `replace`.
- **The walk mirrors the JSON binding's semantics.** Same selection rules, same presence rule (a materialised
  field is a position even when null; an absent map key or out-of-range index is no position), same delivery
  order principle (the tree's own order: field declaration order, index order, map iteration order;
  descendant pre-order), same frontier-materialised-before-delivery guarantee, same root-replace-via-return.
  The format-forced differences are pinned in the package Javadoc: the `Schema` parameter (Avro trees carry
  no types), union flattening (no wrapper level, `position()` keeps the union), and null being the Java
  `null` (accepted by `replace`, unlike the JSON binding which rejects it — JSON has a null node).
- **`replace` splices and never validates.** Record field at its position, array element at its index, map
  value at its key, root through the walk's return. Nothing here encodes or re-encodes; the plugin's encode
  fails closed on a non-conforming tree.
- **The enumeration over-approximates, never under.** Union branches are explicit disjunctions (never
  dropped); any index against an array is a candidate (any length is possible); any name against a map is a
  candidate (keys are unbounded); a wildcard needs a declared position (an empty record yields none); the
  program's `PositionPredicate` is ignored (it can only shrink datum-time matches). A truly-dead selector
  returns `false` exactly; a possibly-dead one returns `true` — the benign direction. Record-level absence
  (null branch, empty array, absent key) is *not* what it detects; it detects schema-level absence.
- **No registry plumbing, no discovery, no caching.** Compile once per configured path at startup; walk per
  member; enumerate once per (schema, program) at artifact build.

## Using it

Javadoc is the contract — see `AvroPathBinding.forEachMatch(Object, Schema, PathProgram, Consumer<Match>)`
for the walk contract (presence, delivery order, unions, the conforming-tree precondition, the depth cap, the
root-replace rule), `AvroSchemaEnumeration.hasCandidates(Schema, PathProgram)` for the enumeration contract
(the over-approximation rules and their error direction), and `AvroSchemaEnumeration.candidateSchemas(Schema,
PathProgram)` for the schema-level candidate set (unions expanded to their branches) that compile-time
callers need for per-candidate checking, and the package Javadoc for the binding-pinned
types. Callers: plugins compile their configured paths once at startup, wrap any `PathCompileException` in
their own configuration exception naming the entry index, walk per member, and run the zero-candidate check
at the same boundary where the registry artifact is compiled.

## See also

- `manipulation-path-core` — the grammar, the compiler, the locator and the depth cap, specified and tested once
- `manipulation-json-path` — the sibling JSON binding whose semantics this binding mirrors
- `manipulation-format-avro-generic` — the `AVRO` schema compiler whose parser artifact the masking plugin composes with this walk; its future path-tracking locator reuse adopts this binding
- `manipulation-schema-registry` — the registry plumbing the masking plugin mirrors (task 2 of the plan)
- `docs/plugin-developer-guide.adoc#path-selection` — the selector's role in plugin configuration
- `dev/adrs/0024-path-selection-static-subset-rfc-6901-locators.md`, `dev/adrs/0025-path-core-internal-library-with-bindings.md` — the durable decisions
- `dev/plans/2026-12-avro-masking.md` — the plan task this module lands
