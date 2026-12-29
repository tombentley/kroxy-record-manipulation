# 0025. `manipulation-path-core` is an internal shared library with per-format bindings

Status: Accepted
Date: 2026-12-23 (decided 2026-12-21, implemented 2026-12-23)
Origin: `dev/plans/2026-12-path-core.md` (deleted; see git history); references ADRs 0023 (validation
vocabulary) and 0014 (module naming)

## Context

Avro masking, Protobuf masking, field-level encryption and domain validation all need the same two things:
*select positions in a payload tree* and *name them with a stable locator*. Duplicating the grammar, the
locator and the depth cap across three or four format modules guarantees drift — four implementations of the
same RFC 6901 rules, four depth guards to get wrong, four places to fix the next grammar bug. The core cannot
import a format (it must not), and a format binding cannot re-implement the grammar (it must not).

## Decision

1. **`manipulation-path-core` is a first-class, internal, format-agnostic library module.** Dependency
   direction: `manipulation-path-core` ← `manipulation-avro-path` / `manipulation-protobuf-path` /
   `manipulation-json-path` ← the masking/encryption/validation plugins. The core depends on nothing but the
   JDK (+ spotbugs nullness annotations per repo convention); the core never depends on a format; a binding
   never re-implements the grammar.
2. **`Match` is format-typed; the core stays format-free.** The core defines a single `Match` interface with
   `Object`-typed accessors (`value()`, `position()`) because position types vary per position and the core
   cannot import a format. Each binding pins its types in its own javadoc (Avro → position `Schema`, value the
   Avro tree family incl. `Utf8` for strings; Protobuf → position `FieldDescriptor`, `String`/`Integer`/
   `ByteString`/`DynamicMessage` values). Consumers that know their binding downcast against it. A generic
   `Match<V, P>` was considered and rejected: it types nothing statically at the call sites that matter
   (position types vary per position) and couples the core to generics noise for zero safety. This is the one
   API-shape judgement call in the core.
3. **The binding's walk, the core's contract.** `forEachMatch(root, positionContext, handler)` lives in the
   binding (it needs the format context). The core provides: the compiled program (`PathProgram`, segment IR —
   `Segment`/sealed `Selector`), the compiler, `Match`, `Locator` (build/escape/parse, public-in-module — the
   `manipulation-format-avro-generic` #38 reuse emits RFC 6901 locators through it), `PositionPredicate`
   (internal) and `DepthGuard`. Depth cap enforcement is the binding's obligation, applied identically through
   the core guard (1024).
4. **Internal and unfrozen, permanently in its 0.x life.** Not SPI-policy covered and never will be while 0.x;
   it may change with the plans that consume it. It carries a README per repo rules (internal API; threat
   model: trusted plugins, untrusted record bytes; the grammar has no injection surface).
5. **The predicate seam is internal from day one.** The compiled program carries a never-null
   `PositionPredicate` (consulted by a binding before it delivers a `Match` — "accept this candidate
   position?"). In this version it accepts everything; no configuration produces anything else. Its only known
   future consumer is the demand-gated `where:` CEL predicate. Masking, encryption and validation all inherit
   the seam for free; none implements a predicate.
6. **No `ServiceFactory`, no discovery, no ordering, no cross-record caching.** The core is a library; there is
   no discovery step. Compile once per configured path at startup; programs are shared and thread-safe.
7. **Performance envelope.** The walk is O(nodes) per entry under the depth cap; deep scan is O(nodes) with no
   allocation on the no-match path. Pathological configs (thousands of `..` entries × huge trees) are the
   Proxy User's CPU; caps on the entry list belong to the plugin plans.
8. **Locator escaping rules exist in this module and nowhere else.** If `ValidationProblem`'s escaping and the
   core's ever diverge, the sink's escaping wins — no code is shared, only the documented RFC 6901 rules.
9. **Consumers that justify the split:** Avro masking, Protobuf masking, field-level encryption, domain
   validation, and `manipulation-format-avro-generic` for #38 (AvroSchemaParser emitting RFC 6901 locators).

## Consequences

- The four features and #38 consume the grammar, locator and depth cap from one owned place; a bug there is
  fixed once, and the property tests (parse → emit round-trips; pointer-as-selector) run for all consumers.
- New formats add a binding module, never core changes; new consumers add plugins, never new selection logic.
- The module ships unwired — nothing depends on it yet; bindings and their plugins land in their own plans and
  PRs.
- If the seam or the IR needs to change while unfrozen, it changes in the plans that own the consumers; ADRs
  0024 and this one are the record.
