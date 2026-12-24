# manipulation-path-core

The shared, format-agnostic path-selection library: one compiled selector grammar, an RFC 6901 locator, and the
`Match` API that every path-based feature in this repository consumes.

## What this module does

Provides the selector grammar (an RFC 9535-flavoured static subset), its compiler (`PathProgram`), the RFC 6901
JSON Pointer locator builder/parser, the `Match` contract a format binding delivers, and the 1024-level depth cap
(`DepthGuard`) every binding enforces. Format-specific knowledge — the walk over a format's tree — lives in
per-format bindings (the Avro/Protobuf/JSON path bindings, which depend on this module); everything about
*selecting positions* and *naming them* lives here, exactly once. Depends on nothing but the JDK.

## Public API

**Internal.** Not covered by the SPI-compatibility policy; unfrozen; may change in any release with the plans that
consume it. Nothing outside this repository should link against it. The public surface: `PathProgram`, `Segment`,
`Selector`, `Locator`, `Match`, `DepthGuard`, `PositionPredicate` and the `PathSelectionException` family. Javadoc is
the contract — the package documentation carries the dialect in one breath and is deliberately precise.

## Requirements

This module owns **no requirement IDs**. It is the selection library the path-based features are specified against:
the Avro/Protobuf/JSON masking plans, the field-encryption plan and the domain-validation plans all cite its
grammar, locator and `Match` contract rather than restating them. Do not mint IDs for grammar behaviour here — the
owning plans cite this module, and the requirements document has no requirements allocated to it.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (first- and third-party, anywhere
on it — the Proxy User owns the classpath; that is the project's accepted top-level risk). A plugin is free to call
this library with any selector it likes, to the same extent it is free to do anything else in-process.

**Untrusted:** Kafka clients, the schema registry, and record bytes — attacker-controllable input the walk sees, and
attacker-influenced configuration content that only reaches this module through a trusted plugin's own config binding.

There is no sandboxing of plugins and no trust boundary between this module and its caller. The selector grammar has
**no injection surface**: selection is structural (no regex, no expression language, no evaluation), terminates
structurally over finite trees, and `#` is reserved. The one resource a hostile configuration can consume is CPU on
deliberately pathological selector lists (e.g. thousands of `..` entries against a large tree) — accepted; caps on the
entry list belong to the plugin plans, not here. Record bytes cannot reach the compiler at all: compilation is a
startup step.

| Threat | Mitigation |
|---|---|
| Pathological selector config (huge trees × deep-scan entries) | No mitigation in the core — O(nodes) per entry, depth-capped; entry-list caps are the plugin plans' concern (documented, accepted) |
| Deep nesting in record bytes (parser exhaustion) | `DepthGuard.MAX_DEPTH` (1024) enforced by every binding's walk via `DepthGuard.check`; Protobuf additionally relies on the wire parser's nesting cap before the walk runs |
| Locator content injection (control characters in keys/names land in logs and problem reports) | The locator is unbounded and raw by contract — escaping/truncation is the sink's job (`ValidationProblem` bounds locators at 256 with `…`); this module never renders locators to logs |
| `#` field-number segments smuggled into config for a format that would misread them | `#` rejected at compile time anywhere in the input, in both selector and pointer modes |
| Selector grammar DoS via adversarial input strings | Hand-rolled, linear-time parser; no regex anywhere; bounded by input length |
| Walking a tree that cycles or is hostile-shaped | Walk is the binding's obligation; the depth guard stops container descent at 1024 everywhere identically |

## Architecture and decisions

- **`manipulation-path-core` ← bindings ← feature plugins.** The core depends on nothing but the JDK; a binding
  depends on the core plus exactly one format; a feature plugin depends on the binding. The core never imports a
  format; a binding never re-implements the grammar.
- **One grammar, two spellings.** The selector (`$`-rooted, whitespace-insignificant) is the configuration syntax;
  an RFC 6901 pointer (`/card/number`, raw text) is also accepted, naming exactly the positions it names — every
  locator this library produces is accepted back as a selector. A canonical decimal token is an index, everything
  else a name. Whitespace inside a quoted name or pointer token is significant.
- **RFC 6901 locators, unbounded here.** `Match.locator()` is unbounded; escaping (`~0`/`~1`) happens at build and is
  the same code path as token escaping in the compiler. Bounding happens at the sink (`ValidationProblem`), not here.
- **One parser for both directions** — paths in as configuration, locators out as reporting; the parse → emit
  round-trip is a property test, not a hope.
- **Format-typed `Match`, format-free core.** `value()`/`position()` are `Object`-typed; the binding pins the types
  in its own javadoc (Avro → position `Schema`; Protobuf → position `FieldDescriptor`). A generic `Match<V, P>` was
  rejected: it types nothing at the call sites that matter.
- **The depth cap is fixed at 1024.** No configuration knob in this version; revisiting it is a family-wide decision.
- **`PositionPredicate` is an internal seam** (never null inside a compiled program; accepts everything in this
  version). Its only known future consumer is the demand-gated `where:` predicate. Nothing implements it today.
- **`#` is reserved** everywhere in the grammar — no `#number` segment of any kind is claimable in this version; see
  the ADR in `dev/adrs/` for the ruling and the recorded `name#42` follow-up.
- **No `ServiceFactory`, no discovery, no caching across records.** Compile once per configured path at startup;
  programs are shared, immutable and thread-safe. Caches belong at the registry-artifact boundary.
- **Locator escaping rules exist here and nowhere else.** `ValidationProblem` escapes independently; if the two
  ever diverge, the sink's escape wins — no code is shared, only the documented RFC 6901 rules.

## Using it

Javadoc is the contract — see `PathProgram#compile(String)` (what the two spellings are and what is rejected),
`Match` (the per-position contract), `Locator` (build/parse) and `DepthGuard`. Bindings call
`PathProgram.segments()` to interpret the position stream; plugins call `compile` once at configuration time and
wrap any `PathCompileException` in their own configuration exception naming the entry index.

## See also

- the format bindings that own their trees' walks and consume this module — `manipulation-json-path`
  (JSON, landed) and `manipulation-avro-path` (Avro, landed; it also carries the Avro schema-enumeration
  mode); the Protobuf binding is not yet landed
- `manipulation-format-avro-generic` — a pure consumer of `Locator.build` (path-tracking locators)
- `docs/plugin-developer-guide.adoc#path-selection` — the selector's role in plugin configuration
- `dev/adrs/0024-path-selection-static-subset-rfc-6901-locators.md`, `dev/adrs/0025-path-core-internal-library-with-bindings.md` — the durable decisions
