# Plan — JSON data redaction (path selection for `JsonNode` trees)

**Status:** proposed 2026-12-31. The six load-bearing decisions below are owner rulings taken during planning
(2026-12-31); they are recorded here as settled, not re-opened.

**Goal.** A Proxy User masks selected parts of JSON records in flight: `$.card.number` →
`"0000-0000-0000-0000"`, `$..cvv` → `"000"` — the `JsonRedaction` plugin, the JSON sibling of `AvroRedaction`.
The member is the tree a read step decoded (`ReadJson`), reached through `Payload#tree()` — no re-parse, no
registry call, no codec reconstruction. Each configured *mask* — a binding `{path, with}` — replaces the values
the path selects with the configured JSON value, spliced verbatim. A member whose paths select nothing is
returned reference-identical.

**Non-goals.**

- No coercion of the replacement, ever (see Settled decision 1) — there is no JSON position typing to coerce
  against. No `RedactionCoercion` analogue.
- No `withBase64` — JSON has no bytes type; a byte-string position is a JSON string and `with` carries it.
- No `encoding` key — JSON has one encoding (RFC 8259, the strict lens); an unframed *tree* re-encodes through
  the bare `JsonCodec`, always.
- No `treeType` pin — JSON has exactly one built-in flavor (`jackson2`, `TreeType.Jackson2`); the pin is vacuous
  and is dropped (the `JsonDomainValidation` precedent).
- No artifact poisoning (see Settled decision 4).
- No filters / slices / predicates in paths — the Tier-0 grammar is untouched (ADR 0024).
- No determinism feature (seeded tokenization/HMAC) — unchanged from the Avro plan; a demand-gated follow-up.
- Nothing for Avro/Protobuf; the Avro plugin is untouched.
- No new module, no SPI changes.
- Not a `JsonPropertyDeletion` replacement: deletion is one primitive (remove); this is replace-with-stand-in.

## Settled decisions (owner rulings, 2026-12-31)

1. **Verbatim splice, no coercion.** `with` (a YAML literal bound as a Jackson `JsonNode`) is spliced into every
   selected position exactly as configured — any JSON value, including `null`. There is no per-position schema,
   so there is nothing to coerce to and no coercion-failure class in the failure taxonomy. This is the
   designed asymmetry with Avro, rooted in ADR 0026 (JSON has no position typing; an open world defeats pinning).
2. **Unframed raw bytes fail permanently.** A `Payload.Bytes` member never reaches a parse in this step; the
   member is read ahead of it by `ReadJson` (which is where schemaless parsing lives). A pipelined member that
   skipped the read step fails permanently naming it. (Deviates from the JSON edit plugins' ergonomics; matches
   `WriteJson`'s posture and the AvroRedaction pattern. One parse per member, no codec configuration on the step.)
3. **The carried entry is optional — coherence-checked when present.** A resolved member (`Payload.Tree`
   carrying the identity a `SchemaResolution` + `ReadJson` head attached) is masked through `Payload#tree()`; a
   member carrying a non-JSON raw type, or an incoherent identity/entry pair, fails permanently (the
   `JsonDomainValidation` rules verbatim). A *schemaless* `Tree` (no identity — `ReadJson` at the head of an
   unframed pipeline) is masked the same way. No identity is not a defect; a foreign JSON-typed tree is.
4. **Dead-mask detection is a best-effort warning, never an error.** A selector that can enumerate zero
   candidate positions against the carried (framed) schema document logs one WARN per (schemaId) naming the
   entry and the schema id — the JSON instance of the ADR 0026 warning idiom, and the redaction-specific case
   (a dead mask leaks the value it exists to destroy). Never an error, never poisoning, never per-record;
   schemaless members get no warning (there is no schema to consult); unpinnable/unknown schema constructs
   (open objects, remote `$ref`s the loader refuses, riddled `not`s) over-approximate to *candidate*.
5. **No admissibility gate.** Conformance is `SchemaValidation`'s job when the Proxy User wants it; this step
   never re-checks it (the `JsonDomainValidation` posture). A tree that is not a Jackson `JsonNode` still fails
   permanently naming the case.
6. **Matched slots are mutated in place on the owned tree** (the AvroRedaction posture), not copied (the JSON
   edit plugins' posture). The tree is produced fresh by the read step and owned by the member; nothing else
   references it; downstream steps in the same pipeline are *supposed* to observe the mask. No-match ⇒ the
   member is returned reference-identical at zero cost; a member that fails mid-walk is never forwarded, so a
   half-mutated tree is never observable. This is a deliberate, documented departure from the
   `JsonPropertyDeletion`/`JsonPatchApplication` no-in-place rule; the reasons are Javadoc/README material.

Derived from the above (not separately ruled): the entry list key stays **`masks`** (the Avro sibling's name);
each entry is `{path, with}` — `with` is required (`with: null` is a present literal splicing `NullNode`);
`withBase64` is an unknown key and fails binding as such. Failure messages name the configured path and the
RFC 6901 locator — never a value, never a replacement fragment. There is no "expected type" in messages (there
is no coercion); the Avro message shape loses one element, documented in the reference page.

## Where the AvroRedaction pattern ports — and where it does not

Ported unchanged:

- **Module and packaging.** Lives in `manipulation-format-json-jackson2` (as `AvroRedaction` lives in
  `manipulation-format-avro-generic`), package `plugin.json.jackson2.redaction`, class `JsonRedaction`,
  `@Plugin(configType = JsonRedactionConfig.class)`, registered in the module's
  `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService`;
  config in `plugin.json.jackson2.config.JsonRedactionConfig`. ADR 0031 naming complied (`JsonRedaction`,
  `.redaction` package, `ref-plugin-json-redaction.adoc`, `#json-redaction`, `demo/json-redaction/`,
  `JsonRedactionIT`). `package-info.java` with the SpotBugs nullness defaults (AGENTS.md).
- **The plugin spine.** `PayloadTransformService` → `configure` (bind/validate entries at startup, wrap in
  `PluginConfigurationException` naming the entry index) → `PayloadTransform.apply` — `Null` reference-identical
  uninspected; `Empty` fails with a `SchemaConformanceException`; `Tree` masked; anything else fails permanently
  naming the missing step/case. `ENTRY_WARNING_THRESHOLD` 100. Path programs compiled once at startup
  (`PathProgram.compile`), `PathTooDeepException` → permanent. Masks apply in configured order; overlapping
  selections last-write-wins; a whole-datum `$` match replaces the root.
- **The walk.** `JsonPathBinding.forEachMatch` (the module's existing binding — `$`, `.name`, `['name']`,
  `[n]`, `*`, `..`; Tier-0; documented ordering) — no JSON path work to do at all; `JsonNodeMatch.replace`
  already demands a `JsonNode`, which is exactly what verbatim splicing supplies.
- **The no-match / identity contract.** No match anywhere ⇒ member returned reference-identical; untouched
  siblings never copied; matched slots mutated in place; a matched member re-tagged and handed back.
- **Re-tag, never retarget.** A matched member is re-tagged with `JsonFramedShells.retagShell(member, bare)` —
  a framed member's own family shell (same id, same `strict` encoding) so tag reuse and identity survive the
  edit; an unframed member is re-tagged with the shared bare `JsonCodec` (tag-equal to the reader's). The
  identity triple rides verbatim; the boundary re-encodes; the framing id is unchanged.
- **Failure policy.** Static messages; configured path + locator, never values; permanent ⇒ member never
  forwarded; temporary/permanent split unchanged (registry faults happen at the resolving step, never here).
- **Presence model** word-for-word the Avro one.
- **Javadoc is the contract**, module README the map, both updated in the same change.

Deviations (each with its forcing reason):

| # | AvroRedaction | JsonRedaction | Why |
|---|---|---|---|
| D1 | `with` coerced per position schema (int/long/…/enum/decimal/bytes/fixed/union declaration order) | `with` spliced verbatim, any JSON value | JSON has no position typing (ADR 0026); nothing to coerce against |
| D2 | `withBase64` for bytes/fixed | dropped | no bytes type in JSON; `with: "…"` carries a string |
| D3 | `encoding: binary\|json` for unframed matched members | dropped | JSON has one encoding; bare `JsonCodec` is always the re-encode shell |
| D4 | `treeType` flavor pin | dropped | one JSON flavor (`jackson2`); vacuous; `JsonDomainValidation` precedent |
| D5 | carried entry **required** (schema is load-bearing: coercion + gate + enumeration) | optional, coherence-checked when present; schemaless trees accepted | the splice needs no schema; requiring one would outlaw schemaless pipelines |
| D6 | admissibility gate (`artifact.validate`) before the walk | none | verbatim splice cannot corrupt the tree structurally; conformance is the previous step's job (`JsonDomainValidation` posture) |
| D7 | zero-candidate ⇒ artifact **poisoned** per (schemaId, flavor) | one WARN per schemaId, best-effort, never an error | ADR 0026's JSON ruling: open world ⇒ no decidable zero-candidate answer in general; warning tier is the JSON family idiom |
| D8 | coercion-failure class in messages (`…cannot be coerced to string`, expected type) | no expected type; messages name path + locator only | follows D1 |
| D9 | shared `CarriedAvro` helper (entry checks, flavor select, gate, shell) | new `CarriedJson` helper factored from `JsonDomainValidation.carriedJsonEntry` + `JsonFramedShells.retagShell`; `JsonDomainValidation` refactored onto it | same drift-prevention role; factoring replaces an inline copy once a second consumer exists |
| D10 | mutation in place (unchanged) — but note the JSON edit plugins deepCopy | in place, with the ownership argument documented | Settled decision 6 |
| D11 | `AvroSchemaEnumeration` (decidable, over-approximating, over the Avro `Schema` graph) | new `JsonSchemaEnumeration` over the **schema document** (`JsonSchemaParser.schemaDocument()`), over-approximating to *candidate* on any undecidability | Settled decision 4 — the largest new component; see below |

## Configuration v1

```yaml
- plugin: ApplyTo
  config:
    recordMember: recordValue     # recordKey and recordValue; one ApplyTo per member
    via:
      plugin: Chain
      config:
        steps:
          - plugin: SchemaResolution   # 1. schema resolved once, at the head — no parse (see <<schema-resolution>>)
            config: { service: registry, framing: confluent }
          - plugin: ReadJson           # 2. the member decoded once, at the read step
          - plugin: SchemaValidation   # 3. (optional) the payload conforms to its schema
          - plugin: JsonRedaction
            config:
              masks:                          # required, at least one entry
                - path: $.card.number         # Tier-0 selector
                  with: "0000-0000-0000-0000"  # spliced verbatim — any JSON value, incl. null
                - path: $..cvv
                  with: "000"                  # every cvv, at any depth
                - path: $.meta
                  with: { owner: "***" }       # a whole subtree, spliced as configured
                - path: $.card.pan_token
                  with: null                    # present literal — splices NullNode (position becomes JSON null)
```

Schemaless pipeline (`ReadJson` at the head, no registry anywhere) works the same; `SchemaResolution` is
optional, and a member carrying no identity is masked without any registry or schema in play.

Entry grammar: `{path, with}` — `path` (required, blank rejected, Tier-0, compiled at startup, errors wrapped
in `PluginConfigurationException` naming `masks[i]`), `with` (required; explicit YAML/JSON `null` is a present
literal). Both-or-neither is unrepresentable with one key; unknown keys fail binding as today. `masks` missing
or empty fails startup naming the expected shape.

## The best-effort dead-mask warning (decision 4) in detail

New component: `plugin.json.jackson2.path.JsonSchemaEnumeration` — `hasCandidates(JsonNode schemaDocument,
PathProgram program)` mirroring `AvroSchemaEnumeration`'s contract (true over-approximates; false is exact;
never throws for schema shape), over the raw schema document rather than a typed graph. Bounded like
`PinnedTypes` (expansion budget 4096, depth 40, local-`$ref` depth 32; unresolvable/remote refs, `not`, and
unknown keywords ⇒ *unknown* ⇒ candidate). Rules, each erring toward candidate:

- `Name{n}` vs an object: candidate if `n` is in `properties`, matches a `patternProperties` regex, or the
  object is open (`additionalProperties` absent/true); if closed and `n` unlisted ⇒ not a candidate — for that
  branch. A pinned non-object branch is not a candidate; any unknown branch forces candidate.
- `Index{n}` vs array ⇒ always candidate (arrays are any length); vs pinned non-array, not; unknown ⇒ candidate.
- `Wildcard` ⇒ candidate against any position that could hold an object or array; pinned exclusively elsewhere ⇒
  not; unknown ⇒ candidate.
- Unions (`anyOf`/`oneOf`/`allOf`) explored as branch disjunctions; `enum`/`const`/`type` pinning as
  `PinnedTypes` classifies them; recursion terminates via visited-set + the caps.

Fired once per (schemaId) per plugin instance (bounded LRU, 256 — the `pinWarned` idiom), at first masked
member under that artifact: `WARN schema id <id>: masks[i] (path '<path>'): no position in the schema can
ever match this path — records under this schema pass through unmasked`. Never an error; a record is never
failed, poisoned or delayed by the analysis; an analysis crash degrades to `LOG.debug` and the member is
masked as if no findings existed. Schemaless members skip the analysis entirely.

**Split option:** if the owner would rather land the plugin small, tasks 1–2 and 4–6 are self-contained; task 3
is separable into its own PR (`JsonSchemaEnumeration` + wiring). Flag at review if wanted.

## Failure output

| Cause | Category |
|---|---|
| Member not resolved / unread (`Bytes`, or no `ReadJson` ahead) | Permanent, naming `ReadJson` |
| `SchemaTagged` — resolving step ran, read step missing | Permanent, naming `ReadJson` |
| Tree carried tree is not a Jackson `JsonNode` | Permanent |
| Identity carried but raw type ≠ `JSON`, or identity/entry disagree | Permanent naming the case |
| Zero-byte member | Permanent (`SchemaConformanceException`) |
| Path deeper than 1024 container levels | Permanent |
| Dead selector under a framed schema | **WARN** (best-effort); records unaffected |
| Registry unreachable/5xx — fails at the resolving step, before this one | Temporary |

No coercion class (D1/D8). Masking can never fail on content — there is no value to reject.

## Presence of the member

Absent (`Null`) passes through reference-identical, uninspected. Zero-byte fails permanently. Unresolved
(`Bytes`) or unread (`SchemaTagged`) fails permanently naming the missing step. Present (`Tree`) masks as
above; the tree is not otherwise inspected — no admissibility gate (D6).

## Ordering

Conformance → domain validation → redaction — the ordering page (`ordering-avro-redaction`) gains a JSON
counterpart note; the docs spell out that a check reading a value must run before the step that destroys it.
Unchanged by this plan beyond adding the JsonRedaction paragraph.

## Architecture and decisions

- **No new module, no SPI changes, no new dependency.** Uses `manipulation-spi`'s `spi.path` (grammar/locator/
  `Match`), the module's existing `JsonPathBinding`/`JsonNodeMatch`, `JsonFramedShells.retagShell`, `JsonCodec`,
  `JsonSchemaParser.schemaDocument()` (task 3 only). `JsonRedactionConfig` follows the `*<Plugin>Config` shape.
- **Dependency direction** unchanged: module → `manipulation-spi` only; nothing may depend on the plugins.
- **`CarriedJson` refactor (D9).** Extract the inline `carriedJsonEntry` from `JsonDomainValidation` into a new
  package-private(+) `CarriedJson` (module root, next to `JsonFramedShells`), adding the shared raw-type and
  identity-coherence checks; `JsonDomainValidation` refactored onto it in the same change. Behaviour of
  `JsonDomainValidation` unchanged — its existing tests are the safety net. `JsonRedaction` consumes it for
  Settlement-3 checks. (If the refactor is considered scope creep at review, duplicate-inline is the recorded
  fallback, not a new decision.)
- **In-place mutation** per Settled decision 6: the tree is the read step's fresh, member-owned artifact;
  `MatchSlot.property`/`element`/`root` splice in place; the no-match path must not pay for a copy. The
  `JsonPropertyDeletion`/`JsonPatchApplication` deepCopy rule is not violated — it is a different plugin family
  (patching/removal semantics); this departure is recorded in the module README's architecture section and in
  the class Javadoc, mirroring how the Avro plugin documents its own.
- **Re-tag via `JsonFramedShells.retagShell`** (one shell-mapping place; family/encoding/header already
  handled); the identity triple rides verbatim; an unframed member re-tags with one shared bare `JsonCodec`
  instance.
- **Naming per ADR 0031:** `JsonRedaction`, `.redaction` package, `JsonRedactionConfig`,
  `ref-plugin-json-redaction.adoc` + `#json-redaction`, `JsonRedactionIT`, `demo/json-redaction/`.
- Failure messages never carry payload content (static + path + locator, bounded 256/256).

## Docs, README and glue checklist

- `manipulation-docs/proxy-user-reference.adoc` — include `ref-plugin-json-redaction.adoc` after the
  `ref-plugin-avro-redaction.adoc` include (line 60).
- New `manipulation-docs/_modules/ref-plugin-json-redaction.adoc` (mirrors the Avro page: abstract, masking-vs-
  validation framing and pointer to `#json-property-deletion` as the *removal* sibling, config example, scalar
  keys section (none beyond `masks` — document their absence from `AvroRedaction`), the `masks` entry grammar,
  what happens to the member (re-tag, no-match identity), dead-mask warning section, presence, failure table,
  ordering subsection `#ordering-json-redaction`, limitations (duplicates permitted on write, `Null` splices
  JSON null anywhere, locator ambiguity for duplicate map keys inherited, schemaless pipeline shape).
- `con-masking.adoc` — the JSON sibling named there becomes `JsonRedaction`; the "schema-valid by
  construction", "poisoned artifact" and "expected type" guarantees reworded for JSON (verbatim splice; warning
  tier; no coercion). `con-fail-closed.adoc`, `con-payload-scope-shapes.adoc`, `proc-codec-using-plugin.adoc` —
  add `JsonRedaction` where `AvroRedaction` is listed as the tree-consuming/payload-scope example.
- `ref-plugin-avro-redaction.adoc` — sibling pointer line updated.
- `proc-installing.adoc` — json-jackson2 row lists `JsonRedaction`.
- `plugin-developer-guide.adoc` — target list extended.
- `ref-migration.adoc` — **no change** (JsonRedaction is not a rename; nothing pre-existing maps onto it).
- Module README (`manipulation-format-json-jackson2/README.md`) — What-this-module-does, Requirements (UC-1
  now evidenced by `JsonRedactionIT` alongside `JsonMaskIT`; note the plugin owns no requirement IDs), Threat
  model (in-place mutation row; dead-mask warning row; no-value messages row), Architecture decisions
  (verbatim splice; tree-only/read-step-required posture; optional entry; warning-not-poison; in-place vs the
  edit plugins' copy rule), See also. Root `README.md` table — the json-jackson2 row lists `JsonRedaction`.
  `manipulation-plugins/README.md` — mention `JsonRedaction`.
- `demo/json-redaction/` — mirrors `demo/avro-redaction/`: `proxy-config.yaml`, a framed schemaful config and
  the schemaless head-of-pipeline shape; README.md per AGENTS.md; records; `.bad-*.yaml` for the warning case.
- spi-compatibility.adoc — no SPI change; no edit (plugins are not individually covered either way).
- `manipulation-it` — `JsonRedactionIT` (below).
- On execution, this plan is deleted in the final PR (the plans convention); durable decisions live in the
  Javadoc, the module README and ADR 0024/0026/0029 where they belong.

## Test plan

Unit tests in-module (`redaction/JsonRedactionTest.java`, `redaction/JsonRedactionFramedTest.java` mirroring the
Avro split):

- **Config binding:** null/empty `masks`; blank path; uncompilable path (message names `masks[i]`); neither
  `with` present ⇒ failure; `with: null` binds (NullNode); path entry `- path: $`; mask order preserved;
  duplicate overlapping entries last-write-wins; >100 entries warn (LOG) not fail.
- **Walk behaviour:** `$` whole-datum replace; `.name`, `['name']`, `[n]`, out-of-bounds index matches nothing,
  `*` over objects and arrays, `..name`/`..*` at any depth; explicit-null positions **are** positions; absent
  members are not; nested replace-after-match isolation (a match below a position another match replaced —
  semantics inherited from `JsonPathBinding`, pinned by test); locator correctness incl. RFC 6901 escaping
  (`~0`/`~1`); depth-cap breach ⇒ permanent (`PathTooDeepException` mapped).
- **Transform semantics:** schemaless `Tree` masked, re-tagged bare; framed in-band member re-tagged with
  confluent shell, id unchanged, re-parses equal except matched slots; framed header member re-tagged with
  header shell; unframed schemaful member (`SchemaResolution { schema: … }`) works and re-encodes; no-match ⇒
  reference-identical (and for a framed member the retained original bytes would re-emit — assert the returned
  object is the same instance); coercion-failure class **absent**; `masks` order honoured; failure mid-walk ⇒
  nothing forwarded (member fails; earlier in-walk mutations die with it).
- **Case table:** `Bytes` ⇒ permanent naming `ReadJson`; `SchemaTagged` ⇒ permanent naming `ReadJson`;
  `Empty` ⇒ `SchemaConformanceException`; non-`JsonNode` tree ⇒ permanent; carried raw type ≠ `JSON` ⇒
  permanent; incoherent schemaId/entry pair ⇒ permanent; identity-less (schemaless) framed/unframed tree ⇒
  masked fine.
- **Warning (task 3):** closed schema (`additionalProperties: false`, `properties` lacks the name) + matching
  entry ⇒ exactly one WARN naming entry and schema id even across repeated members; open schema ⇒ silent;
  structurally broken schema ⇒ swallowed to debug, member masked; `anyOf` branch pinning ⇒ candidate; schemaless
  ⇒ analysis never consulted; LRU bounds the warn-once memory (256).
- **ServiceRegistrationTest** — `JsonRedaction` added to the expected set.
- **IT — `manipulation-it/…/JsonRedactionIT.java`** (tag `integration`): (a) schemaless topic, produce masked
  record through the proxy, consume, assert stand-in values and untouched sibling fields; (b) framed JSON with
  mock registry (`MockRegistry`) — `SchemaResolution → ReadJson → SchemaValidation? → JsonRedaction` — same
  assertions, framing id unchanged; (c) a record whose value is not JSON ⇒ produce fails `INVALID_RECORD`;
  (d) dead-mask warning observed in proxy logs (best-effort; may be dropped if log capture is awkward).

## Task breakdown

1. **Plugin core** — package, `package-info`, `JsonRedactionConfig`, `JsonRedaction` (configure/bind/walk/re-tag,
   all Settlement decisions except 4), services registration, `ServiceRegistrationTest`, unit tests (config +
   walk + transform + case table). Green.
2. **Carried-entry factoring** — `CarriedJson` extracted from `JsonDomainValidation`; both plugins consume;
   coherence-check tests on both; `JsonDomainValidation` untouched in behaviour. Green.
3. **Dead-mask warning** — `JsonSchemaEnumeration` (schema-document walk, caps, over-approximate), once-per-
   schemaId WARN wiring in the transform, tests. Green. (Separable PR — see Split option.)
4. **Docs** — proxy-user-reference include + new page; con/proc/ref cross-ref updates; module README + root
   README + plugins README; docs build clean.
5. **IT + demo** — `JsonRedactionIT`; `demo/json-redaction/` + README.
6. **Close out** — delete this plan; full build (`mvn verify` incl. integration-tagged tests where the CI
   profile permits); AGENTS.md-mandated README review of every touched module in the same change.

Rough sizing: tasks 1–2 are one reviewable PR; 3 optionally another; 4–6 a third.

## Acceptance criteria

- `$.card.number` masks a nested string; `$..cvv` masks at any depth; `$.a[*].b` masks every array item/member;
  `$` replaces the whole datum; explicit-null positions are masked, absent ones are not.
- Matching nothing returns the member **instance-identical** (asserted); matching at least one position re-tags
  the member (id and framing unchanged; siblings untouched) and the boundary re-encodes once.
- A `Bytes`/`SchemaTagged` member fails permanently naming `ReadJson`; zero bytes fails closed; a foreign tree
  fails permanently; all static messages carry no payload values.
- A dead path against a framed closed schema produces exactly one WARN (task 3) and never fails a record;
  schemaless members never trigger it.
- Docs build; ITs pass in-VM; the module README's requirements/threat-model/architecture sections reflect the
  as-built plugin; `JsonRedaction` appears in the services file, the registry test, the docs include list and
  both READMEs.

## Open questions (deliberately deferred, not silently decided)

- Filters/predicates — demand-gated (ADR 0024); unchanged.
- Seeded tokenization/HMAC — a follow-up, as for Avro.
- Pinned-type-contradiction **warning** on the replacement node class (decision 1 recorded only verbatim
  splice; a warning on `with: 42` spliced into a pinned-string position is coherent but not requested — add if
  wanted, it is task 3's machinery).
- The dead-mask warning's exact wording and whether the WARN should also fire for schemas with unresolvable
  local `$ref`s at branch granularity — settled during task 3 review against real schemas.
- Whether `demo/json-redaction` ships in this change or as a follow-up — scheduling decision, not design.
