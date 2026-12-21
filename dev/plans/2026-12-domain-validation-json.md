# Plan — Domain validation: JSON (`JsonDomainValidate`) — demand-gated, not scheduled

**Status:** proposed 2026-12-21 as a design direction only. **Not scheduled; not in any task sequence.** Do not
implement against this document. It exists so the umbrella plan can state precisely why JSON is deferred and
what adoption would require. If a named requirement appears, this plan gets rewritten (against the umbrella
plan's decisions) before any code lands.

**Goal (if ever adopted).** A `JsonDomainValidate` payload-scope plugin (nested in `ApplyTo`) running the same
`{path, check, message}` entries `2026-12-domain-validation.md` specifies against Jackson-tree JSON members —
so a business rule that makes sense for Avro/Protobuf ("postcode must match the GB pattern", "end ≥ start") can
be enforced for JSON-framed or unframed JSON members without a bespoke plugin.

## Why JSON is not in the Avro/Protobuf sequence

1. **JSON Schema already covers much of the niche.** `pattern`, `minimum`/`maximum`, `minLength`/`maxLength`,
   `enum`, `const` — networknt's validator enforces them today (with #35 RE2-backed patterns in flight). The
   genuinely uncovered ground is: cross-field invariants (schema can express `if/then` but operators resist
   writing it), exact-integer/decimal comparisons at scale, and business vocabulary the schema author doesn't
   want to encode. Narrower than Avro/Protobuf, where *no* domain-rule machinery exists at all.
2. **The selection machinery does not exist.** There is no `manipulation-json-path`; the only own-grammar
   path code today is planned for Avro/Protobuf. JSON today selects via Jayway (`JsonRemoveProperties`) —
   dialect drift, legacy filter syntax, and not the Tier-0 grammar. Reusing Jayway would fork the family's
   selection semantics per format, which is exactly what path-core exists to prevent. Adopting JSON means
   **first** landing a JSON binding of `manipulation-path-core` (`manipulation-json-path`: present-key walk
   over `JsonNode`, locator from object keys/array indices — straightforward, the walk is the simplest of the
   three, no schema context for positions since JSON has no position typing).
3. **Fetch-time enumeration is unavailable.** Decision 6 of the umbrella plan (zero-candidate poisoning at
   artifact-build time) relies on schema enumerability; JSON Schema does declare property names, so an
   approximation is possible (warn when a `.name` segment matches no property name *anywhere* in the schema) —
   but it is an approximation (open objects, `additionalProperties`, `patternProperties` defeat it).
   `onNoMatch` would carry more weight; the plan must re-examine Decision 7 for JSON rather than copy it.
4. **Conversion is trivial but exact.** `JsonNode → CheckValue` is lossless and obvious (`DecimalNode` keeps
   exact `BigDecimal` — better than Avro's logical-typing gymnastics; `IntNode`/`LongNode`/`BigIntegerNode` →
   `Int`/`Uint`; `TextNode` → `String`; `BinaryNode` → `Bytes`; objects/arrays recursive; `NullNode` → `Null`).
   This is the one part of JSON that is strictly *easier* than Avro/Protobuf.

## What adoption would require (sketch, not committed)

1. `manipulation-json-path` — a path-core binding over Jackson `JsonNode` (the simplest binding: no schema
   context, positions typed by node class). Unit tests mirror the core's binding contract.
2. `JsonDomainValidate` — plugin; registry machinery is the existing `JsonSchemaParser` path (unframed JSON or
   Confluent-framed JSON — decide framing surface then); no artifact-compile-time poisoning (no position
   typing) — checks compile against an **untyped** (`dyn`) environment at config time; `this`/`value` untyped.
3. Umbrella decisions 1–5, 8–10 carry over unchanged (message policy, read-only, fail-closed, ordering,
   threat model). Decision 6 degrades to "best-effort schema-hint warning" or is dropped. Decision 7 likely
   becomes load-bearing (default stays `fail`).
4. IT + docs + the same umbrella acceptance criteria otherwise unchanged.

## Acceptance criteria (when scheduled)

Same as the umbrella plan, with Decision 6 replaced by: zero cel compilation on the record path (compile once
at config time against the dynamic environment), and unmatched-in-record behaviour per Decision 7.

## Why this is the right shape of "no"

JSON gets its plan rewritten when a concrete operator asks for it, at which point the umbrella decisions are
settled and the work is one binding + one plugin. Until then this file is a placeholder so the deferral is
written down with its reasons, not folklore — the failure mode of "JSON support, obviously" sneaking into an
Avro PR.
