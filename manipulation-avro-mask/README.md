# manipulation-avro-mask

The Avro masking plugin: rewrite the values at selected positions of Confluent-framed Avro record
members in flight, as a payload-scope step.

## What this module does

**AvroMask** — a payload-scope plugin, nested in an `ApplyTo` step targeting `recordKey` and/or
`recordValue`, behind a `SchemaResolution` (+ `ReadAvro`) step in the same pipeline. For each member it walks the Avro generic
tree with each configured mask — `{path, with | withBase64}` — splices a replacement coerced to the
position's schema into every selected position, and re-encodes the member with the same schema id it
arrived with. A member whose paths select nothing is returned reference-identical; framing itself is
never touched here (the resolving head strips it, and a shell equivalent to the carried one re-applies it at the
`ApplyTo` boundary — tag-equal, so downstream reuse keeps working). The datum is the tree the read step decoded,
reached through `Payload#tree()` — no re-parse, no registry call; the carried entry is authoritative.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release
with the plans that consume it. Proxy Users configure the plugin by name (`AvroMask`); nothing outside
this repository consumes its Java types. Javadoc is the contract — the class Javadoc carries the
configuration blocks and the semantics. No Proxy User-facing identifier beyond the plugin name.

## Requirements

This module owns **no requirement IDs**. It is the Avro masking plugin: it owns the coercion engine and the
per-artifact zero-candidate poison policy; the selection grammar, the locator and the schema-enumeration
mode live in `manipulation-path-core` and `manipulation-avro-path`. Do not mint IDs here — the behaviour is
specified by the class Javadoc and the `docs/` pages.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (the classpath-ownership
accepted risk is the project's top-level decision — the Proxy User owns the classpath). **Untrusted:** Kafka
clients, the schema registry, and record bytes — attacker-controllable input.

There is no sandboxing of plugins and no semi-trusted tier. Values flow only into a closed, terminating,
no-I/O coercion engine (no expression language, no regex, 1024 walk depth, literal capped at 1024 levels);
a hostile producer can at worst fail the record permanently (fail closed — the point) or burn CPU
proportional to the tree.

| Threat | Mitigation |
|---|---|
| Record bytes cause a permanent failure | That is the design: a member that cannot be masked fails the member, `onError` policy governs |
| Payload content leaks into logs/`recordErrors`/exception messages | Failure messages carry the configured path + bounded RFC 6901 locator + the expected type at the position — never payload values, never replacement fragments, never bytes |
| Hostile configuration (dead selectors, renamed fields) | A selector that enumerates zero candidate positions poisons the artifact at first use: permanent failure naming entry + schema id; every record under that artifact fails identically; a different artifact is unaffected. Optional-position absence in a record is normal and passes — poisoning fires only when no record under the schema could ever match |
| Coercion abuse (giant replacement literals, deep nesting) | The configured literal is the Proxy User's (trusted); the coercion walk is capped at 1024 container levels; a literal nesting deeper fails permanently |
| Precision/scale smuggling in decimals | Replacements must fit the position's decimal scale *and* precision; `fixed` positions enforce exact byte length; excess digits are refused, never rounded |
| Out-of-range / lossy numerics | Lossless-or-fails: integers are range-checked per target, floats refuse finite→non-finite narrowing, decimals are exact two's complement |
| Deep scan (`$..cvv`) cost on large trees | O(nodes) per entry, bounded by the tree ceiling — the Proxy User's CPU; documented, accepted |
| Partial masking on failure | A member whose masking threw is never forwarded; earlier splices in the same walk die with it — the record never reaches the cluster half-masked |
| Registry outage blocks records on the assembly thread | Never: this step performs no registry I/O — the carried entry rides the payload; the resolving step's fetch is the only contact, on the client's executor; poison verdicts cached (bounded, 256 pairs) |
| Non-conformant payload | Conformance is the previous steps' job; the datum is re-checked at the admissibility gate (the same tree-typed check `SchemaValidation` runs) — a foreign or mis-shaped tree fails with `SchemaConformanceException` before any position is walked |

**Not a boundary:** the registry is consulted for schema *resolution* only — a Proxy User who wants schema
conformance enforced must run `SchemaValidation` ahead of this step (this plugin never re-checks conformance).

## Architecture and decisions

- **`manipulation-path-core` (grammar) → `manipulation-avro-path` (walk + enumeration) ← this plugin.**
  The plugin owns configuration binding, the YAML-literal → Avro-value coercion engine, the registry
  plumbing and the mask pass. It never re-implements the grammar or the tree walk.
- **Coercion is to the position's schema, never to the wire.** Replacements are coerced against the schema
  of the position selected (unions try declaration-order branches; the first branch the value fully coerces
  to wins), built as real `GenericData` trees (`Record`/`Array`/`Fixed`/`EnumSymbol`/`Utf8`), so the
  re-encode downstream of the walk sees exactly the shapes the reader would have produced. Enum symbols must
  exist; decimal strings must fit scale and precision; `fixed` sizes are exact; missing record fields and
  extra keys are errors (no defaults invented). A whole subtree may be replaced with a conforming literal.
- **No match ⇒ reference-identical.** The member transits untouched — zero encode cost, byte-splice preserved.
  Matching slots are mutated in place on the owned tree; untouched siblings are never copied; masks apply in
  configured order and overlapping selections are last-write-wins. Unless nothing matched, the member is
  re-tagged with a shell equivalent to the carried one (same family, same schema id, same encoding — rebuilt so
  downstream tag reuse keeps working), and the boundary re-frames through it. `AvroMask` never parses.
- **Zero-candidate selectors poison the artifact** at the same boundary where the registry artifact is compiled
  (per `(schemaId, flavor)`): every configured entry is enumerated with
  `AvroSchemaEnumeration#hasCandidates`; a zero answer can never match any record under that schema, so it fails
  the artifact permanently. Record-level absence of an optional position is not poison. Poison verdicts are
  cached with the artifact (bounded, 256 pairs).
- **There is no byte-path fallback — ever.** A member that is not a resolved AVRO tree fails permanently
  naming the missing step (`Bytes` — no resolving step; `SchemaTagged` — no read step) or the case (a tree
  whose datum is not admissible to its schema fails with a `SchemaConformanceException`). An unframed member
  whose positions match needs its wire encoding declared with `encoding: binary|json` — an unframed member's
  carried encoding is not observable, and an unframed matched member without `encoding` fails permanently
  naming the key.
- **Ordering is the Proxy User's to compose:** conformance → domain validation → masking/encryption. This
  plugin cannot enforce it — the developer guide and the proxy-user-reference state it.
- **No SPI change** — new internal module; nothing in `manipulation-core` moved.

## Using it

Configure the plugin nested in an `ApplyTo` targeting the member — see the class Javadoc for the exact YAML
(`treeType`, `encoding`, the `masks` entries) and the coercion rules. Javadoc is the
contract; this README is the map. A mask whose replacement cannot coerce to the position's type fails the
member permanently naming path + locator + expected type.

## See also

- `manipulation-avro-path` — the walk and the schema-enumeration mode the poison policy consumes
- `manipulation-path-core` — the grammar and the locator
- `manipulation-format-avro-generic` — the strict `AvroSchemaParser` artifact, the shells, `CarriedAvro`, the built-in `AVRO`
  compiler
- `manipulation-registry-confluent`, `manipulation-core` — the Confluent framing and the registry client/cache (used at the resolving step; this step never calls it)
- `manipulation-avro-validate` — the sibling domain-validation plugin (same plumbing, validation semantics)
- `manipulation-json-path` / `manipulation-json-validate` — the JSON side of the family
- `docs/plugin-developer-guide.adoc` — masking as a pipeline citizen; `docs/_modules/con-errors-and-failure-semantics.adoc` — the failure model
- `dev/adrs/0024-path-selection-static-subset-rfc-6901-locators.md`, `dev/adrs/0025-path-core-internal-library-with-bindings.md`, `dev/adrs/0027-deframing-at-the-head.md` — the grammar, the module split, the framing head (ADR 0027; superseded in part by the payload-pipeline-split plan)
