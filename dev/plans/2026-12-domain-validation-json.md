# Plan — Domain validation: JSON (`JsonDomainValidation`)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the framed mode is `SchemaResolution → ReadJson → …`; the `Deframe` name is gone with the fused head. Failure-mode tables otherwise unchanged.


**Status:** proposed 2026-12-21. Scheduled, for uniformity with the Avro/Protobuf plans (owner ruling,
2026-12-21) — not demand-gated. **Revised 2026-12-23** (entry grammar: kind-discriminated nested form; ADR
0026). **Amended 2026-12-24** (framing moves to the head — `Deframe` strips framing once and the payload carries
the schema identity; `dev/plans/2026-12-framing-pipeline.md`, ADR 0027): framed mode below no longer
reads the frame itself — it resolves `Payload.schemaKey()` and tag-reuses the artifact codec.
Companion to `2026-12-domain-validation.md` (read it first: message policy,
module architecture, min/max multiplicity, `ValidationException`, failure semantics — all carry over). Depends on
`manipulation-path-core` (ADRs 0024/0025/0026) and lands a new binding: `manipulation-json-path`. JSON is the uniformity case: same
entry shape, same check engine, same failure type — with no position typing and two parse modes (framed vs
unframed).

**2026-12-29 update:** tasks 2 and 3 landed (`JsonDomainValidation` in `manipulation-json-validate`;
`manipulation-json-validate` and `manipulation-json-path` in the reactor). `JsonDomainValidationIT` covers both
modes produce-side (unframed strict JSON and framed behind `Deframe`), the hostile-interpolation failure
assertion, unrelated members, the fail-closed cases (framed member without `Deframe`; framed bytes in unframed
mode) and the multiplicity contract (`minMatches` 1/0, `maxMatches` 1/0). The docs sweep landed with the
umbrella's closing change (proxy-user-reference `JsonDomainValidation` entry; developer-guide domain-validation
section; ADR 0028).

**Goal.** A `JsonDomainValidation` payload-scope plugin (nested in `ApplyTo`) running the same
`{path, checks}` entries against JSON members. Example:

```yaml
- path: $.address.postcode
  code: gb-postcode-format
  minMatches: 1                 # every record must carry a postcode
  checks:
    - kind: string
      check: "value.matches('^[A-Za-z]{1,2}[0-9][0-9A-Za-z]? ?[0-9][A-Za-z]{2}$')"
      message: postcode is not a GB format
```

**Non-goals.** The cross-format non-goals apply (no expression language in the selector, no mutation, no Java
backend). JSON-specific:

- **No Jayway.** Selection is the Tier-0 grammar over `JsonNode` via a new binding; the family does not grow a
  second selection dialect for one format (Jayway stays where it is, for `JsonPropertyDeletion`, untouched).
- **No JSON Schema authoring in this plugin.** Schema conformance stays with `SchemaRegistryValidate` /
  `JsonSchemaParser`; this plugin only runs business-domain checks. Ordering docs show conformance → domain
  → (any) mask steps.
- **No schema-aware position typing.** JSON has no schema position types; position identity = the node class at
  the position. `checks` compile against an untyped environment (see Decisions).
- **No observe-only mode** (umbrella Decision: fail or pass).

## Settled decisions (JSON-specific; the umbrella plan carries the shared ones)

1. **`manipulation-json-path`: a path-core binding over Jackson `JsonNode` — the simplest of the three.**
   Walk present keys/elements; `$`/name/bracket/wildcard/deep-scan/index all map directly onto the tree
   (object → string keys, array → indices). Locator: RFC 6901 from object keys (escaped `~0`/`~1`) / array
   indices (decimal). No schema context, no union/oneof, no presence model beyond file-carries-it: an absent
   key is uncheckable (`minMatches` governs); a key present at `""`/`null`/`false`/`0` on the wire **is** checked.
   Duplicate object keys: the strict JSON codec rejects them before this plugin ever sees the tree (the parse
   path, Decision 2), so duplicate-key semantics never arise — unlike Protobuf, say so in the README.
2. **Two parse modes, one config discriminator: `service`.**
   - `service` configured (a registry named service): the member is Confluent-framed JSON **stripped by the
     `Deframe` head** (2026-12-24 amendment): framing `require` → `schemaForIdAsync(id)` → `JsonSchemaParser`
     artifact (compile-at-fetch, poison-cached per `(schemaId, flavor)` as for the other formats) → strict
     parse → the payload downstream carries the schema id in its codec tag (`Payload.schemaKey()`); this plugin
     reads via a tag-reused codec — **no frame, no framing code** → **domain checks only** (conformance is the
     previous step's job; if the Proxy User wants schema enforcement they run `SchemaRegistryValidate` first or
     after — either way, this plugin never re-checks conformance). Service configured but the member carries no
     `schemaKey()` ⇒ **permanent** ("deframing step not configured"), failing closed. The schema, when present,
     is used **only** for the best-effort warning in Decision 3.
   - `service` absent: the member is **unframed strict JSON** — parsed with the same strict codec
     (`readFeatures`/`deserializationFeatures` overrides as for `JsonPropertyDeletion`); no registry, no
     schema, no framing bytes are read or written. Framed-magic-byte members in this mode fail as malformed
     JSON (fail closed, correct).
   There is no half-framed ambiguity: presence of `service` plus a deframed member *is* the declaration of
   framing (the discrimination moved into the payload's codec tag — 2026-12-24 amendment).
3. **No artifact-build-time enumeration; checks compile untyped at plugin-config time.** With no position
   typing, there is no Decision-6 poisoning for JSON — and under the nested grammar there is **no
   exhaustiveness** either (there is nothing to enumerate). `kind:` in JSON is a **runtime node-class filter**,
   not a compile-time gate: a matched node whose class no sub-check admits is skipped silently —
   **fail-open, not fail-closed**. (The flat untyped cut failed closed almost by accident — CEL
   `matches(int)` raises a runtime error, mapped to a permanent failure. Under the mandatory-`kind` nested
   form that path cannot occur, and its silent absence is accepted — owner ruling 2026-12-23, "JSON is a
   PITA … draw the line somewhere".) Every sub-check's predicate is compiled at plugin initialization against
   an untyped environment (`value`: `dyn`; `this`: `dyn`). Type errors the CEL checker can prove without type
   information (unknown functions, arity, syntax) surface at startup; misspellings of `value`/`this` surface at
   startup; everything else is a runtime `false` on the record path. Sub-check **kind sets are still required,
   closed-set, list-valued, and pairwise disjoint per entry** (binding-time rejection, same as the typed
   formats). **Best-effort uncovered-candidate warning**: when a framed schema is in play and a position's type
   is pinned by the schema (or an `anyOf`/`oneOf` enumeration) to a CEL-mappable set, an uncovered branch or
   an unreachable sub-check logs a warning naming the entry — explicitly **not** an error
   (`additionalProperties`/`patternProperties`/open objects defeat it), the sibling of the zero-candidate
   warning and reported the same way. `minMatches: 1` is the presence guard (no schema-wide poisoning in JSON);
   `minMatches: 0` is the explicit when-present spelling. In unframed mode there is no schema to consult at
   all; the warning simply never fires.
4. **Conversion matrix (JsonNode → `CheckValue`) — exact, the nicest of the three formats.** Per matched
   position, lazily; declaration (file) order for objects; arrays as lists:

   | JsonNode | CheckValue | CEL type | Note |
   |---|---|---|---|
   | `TextNode` | `String` | `string` | |
   | `IntNode`, `ShortNode`, `ByteNode` | `Int` | `int` | within int64 |
   | `LongNode` | `Int(long)` | `int` | |
   | `BigIntegerNode` | `Int` (≤ int64) else `Uint(BigInteger)` | `int` / `uint` | exact |
   | `DecimalNode`, `FloatNode` | `Decimal(BigDecimal)` | `double` | exact in model; CEL double approximation (umbrella Decision 3) |
   | `DoubleNode` | `Double` | `double` | relaxation path only (`DecimalNode` otherwise) |
   | `BooleanNode` | `Bool` | `bool` | |
   | `BinaryNode` | `Bytes` | `bytes` | |
   | `NullNode` / missing field | `Null` | `null` | missing field ⇒ no position (not `Null`) |
   | `ObjectNode` | `Map` (file order) | `map` | |
   | `ArrayNode` | `List` | `list` | |

   The `JsonCodec` produces `DecimalNode` for every non-integer literal, so the `DoubleNode` row is reachable
   only under a configured relaxation (`USE_FLOAT_FOR_DOUBLE`) — documented, same rule as `con-numbers-in-trees`.
5. **`this` binding.** Whole converted document as nested `Map`/`List` (untyped); `value` per position.
   Cross-field invariants identical in shape to the Avro/Protobuf plans (`this['end'] >= this['start']`),
   evaluated untyped.
6. **Walk allocation sanity.** Deep scan allocates nothing on positions it doesn't select; conversion allocates
   per *matched* position only (umbrella Performance section). The JSON tree itself is already materialised by
   the parse — validation adds no copy of unselected data.
7. **Uniformity is the acceptance bar.** Same entry shape (`path`, `code?`, `minMatches`, `maxMatches?`,
   `checks: [{kind, check, message}]`),
   same `ValidationException` on failure, same `{plugin, outcome}` metric, same `INVALID_RECORD` mapping, same
   ORDERING (conformance first, then domain, then nothing-else-destroys-the-values). A Proxy User migrating
   from `AvroDomainValidation` to JSON changes one plugin name and nothing else — with the two documented
   asymmetries (kind is a runtime filter; no exhaustiveness) stated where the entries are documented.

## Plugin behaviour

Payload-scope step, nested in `ApplyTo`. With `service`: mirrors `SchemaRegistryValidate` minus conformance
(2026-12-24 amendment: `Deframe` parses once via the artifact and tags the tree `(shell, id)`; the plugin
tag-reuses that codec — no re-parse → checks → reference-identical member on success /
`ValidationException` on any failure). Without `service`: unframed strict parse → checks → same outcomes. Empty
member ⇒ fail closed; `Payload.Null` ⇒ reference-identical pass (presence-model default). `validations` in
configured order; collect-all; ≤10 problems; `code` per entry (default `domain-validation`); static `message`
per sub-check; sub-check kinds pairwise disjoint per entry; `minMatches` required per entry.

## Task breakdown (one PR each)

1. **`manipulation-json-path`** — module + pom + README: path-core binding over `JsonNode`; locator from
   object keys/indices; unit tests (nested objects/arrays, deep scan, wildcard, bracket-quoted names with
   escapes, indices bounds, `$` root, empty-document edge cases).
2. **`manipulation-json-validate`** — module + pom + README (internal; threat model): `CheckValues` converter
   (matrix above; `DecimalNode` exactness tests first), `JsonDomainValidation` plugin (config-time untyped CEL
   compilation, `service`-discriminated framed/unframed modes, kind-as-runtime-node-class-filter dispatch,
   min/max multiplicity over all node classes, problem assembly, config
   rejections). Unit tests: dyn compile (syntax/arity/unknown-function errors at init; unknown names pass
   compile and fail false at runtime — documented), framed vs unframed, kind filter dispatch per node class
   (non-admitting node class ⇒ skipped silently, asserted; `minMatches` still counts the node — asserted),
   dyn `this` invariants, uncovered-branch / unreachable-sub-check **warning** (not error) with a framed schema
   pinning the position — no poisoning, by design; unframed mode emits no schema-derived warnings.
3. **IT + docs fold-in** — `JsonDomainValidationIT` alongside the umbrella task-5 `DomainValidateIT` (unframed
   AND framed produce-side cases; `INVALID_RECORD` carries locator + static message with hostile
   interpolation payload; unrelated member untouched; `minMatches: 1` and `minMatches: 0` both asserted). Proxy-user-reference gains the
   `JsonDomainValidation` entry (docs land with the umbrella task-5 sweep, not here).

## Acceptance criteria

- Success ⇒ reference-identical member (asserted) in **both** modes. Any failing entry ⇒ permanent
  `ValidationException`; `recordErrors` carry code + RFC 6901 locator + static message only (hostile
  interpolation payload asserted).
- Unframed mode rejects framed bytes as malformed JSON (fail closed); framed mode without `Deframe` fails
  permanently naming the missing step (fail closed); the mode is decided by `service` presence plus a deframed
  member and nothing else (asserted both).
- Checks compile at plugin-init time: syntax/arity/undefined-function errors fail startup; record path performs
  zero cel compilation (counting harness).
- `DecimalNode` exactness: `Decimal('123456789012345678.90').compareTo`-backed bounds hold exactly; `1e400`
  (out of `double` range) parses and checks as exact decimal per the strict codec (asserted).
- Deep scan `$..postcode` checks every occurrence; wildcard `$.items[*].sku` checks all elements; missing key
  ⇒ cardinality semantics (`minMatches: 1` rejects absence, `minMatches: 0` accepts it, `maxMatches: N` rejects
  excess matches — `maxMatches: 0` asserts absence) asserted.
- A non-admitting node class at a selected position is skipped silently — a `kind: string` entry over an
  `IntNode` is never a problem (asserted, documented fail-open); the position still counts toward the match
  set, so `minMatches: 1` with exactly this one int position passes with nothing checked (asserted), while
  the same entry with an absent position fails with locator `""` (asserted).
- A framed schema pinning `$.address.postcode` to `string` with an entry covering only `kind: int` logs the
  unreachable-sub-check warning naming the entry; the artifact is **not** poisoned and the check never fires
  (asserted) — JSON has no exhaustiveness enforcement, by design.

## Open questions

- Whether the framed mode should *also* run conformance when `service` is set (i.e., domain validate implies
  schema-validate unless `skipConformance: true`) — rejected as default (ordering is the Proxy User's to
  compose; plugins stay single-purpose) but revisit with operator evidence.
- Startup-grade path/property checking for JSON — partly absorbed by Decision 3 (framed-schema uncovered/
  unreachable warnings, never errors). Full schema-assisted enforcement remains demand-gated; JSON keeps
  runtime `kind` filtering and `minMatches` as its only hard guards, by owner ruling (2026-12-23).
- JSON Schema `$data`-style unevaluated pruning interplay — JSON Schema's problem, not ours; noted.
- `manipulation-json-path` reuse for masking-style JSON steps (`JsonPropertyDeletion` migration onto the
  own-grammar binding) — a separate, later plan; this binding is deliberately masking-compatible (Match
  `replace()` semantics) so that migration costs nothing when wanted.
