# manipulation-format-json-jackson2

JSON (RFC 8259) payload codec and JSON manipulations for the payload-scope SPI: a Jackson 2 `JsonCodec`,
`ReadJson` (the JSON arm of the payload pipeline's read stage), `WriteJson` (the JSON arm of the write stage),
`JsonPropertyDeletion`, `JsonPatchApplication` and `JsonRedaction` — the reference format module. Also home of the built-in `JSON`
schema compiler and its `PayloadParser<JsonNode>` artifact (`JsonSchemaParser`), the JsonNode path binding
(`plugin.json.jackson2.path`), the shared carried-entry plumbing the payload-scope plugins consume
(`CarriedJson`) and the `JsonDomainValidation` domain-validation plugin
(`plugin.json.jackson2.validation`).

## What this module does

This module teaches the pipeline JSON. `JsonCodec` parses RFC 8259 documents into Jackson 2 `JsonNode` trees
(tagged `(JsonCodec.class, null)` — JSON is schemaless) and encodes them back. `JsonPropertyDeletion` deletes
properties matching Proxy User-configured JSONPaths; `JsonPatchApplication` applies a configured RFC 6902 patch. They are
payload-scope plugins — typically nested under `ApplyTo` in a record-scope step, or under `Chain`.

`JsonSchemaCompiler` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompiler`)
is the built-in compiler for registry-served `JSON` documents (strict parse, dialect from `$schema`, remote
`$ref`s never fetched). Its artifact, `JsonSchemaParser`, is one object owning parse and schema check — a
`PayloadParser<JsonNode>` consumed by the pipeline as a payload-scope step's head. The raw type (`JSON`) and
the tree token (`jackson2`) identify it across releases. Both sit on one shared strict mapper with pinned
`StreamReadConstraints`, shared with `JsonCodec`'s parse path. The artifact exposes `schemaDocument()` — the raw
schema document, for consumers that reason over the schema itself (the JSON domain-validation plugin's
best-effort pinned-type warning).

`ReadJson` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService`;
the plugin type name is `ReadJson`) is the read stage for JSON members. Two shapes are accepted: a
`Payload.Bytes` (schemaless — parse and go; no schema, no registry, no framing: the new capability the fused
head could not express) and a `Payload.SchemaTagged` of raw type `JSON` with the resolved schema riding it (the
validating artifact is never read — validation belongs to `SchemaValidation`). It parses the member exactly
once, on the shared strict mapper (Proxy User `readFeatures`/`deserializationFeatures` overrides apply;
unknown names fail configuration), and produces a `Payload.Tree` tagged for the member's framing — retaining
the original member bytes verbatim. `Null` passes through reference-identical; `Empty`, foreign raw types,
id-only members and `Tree` members fail permanently, the first naming the zero-byte rule and the others naming
what is missing.

The `path` subpackage (`plugin.json.jackson2.path`) is the JSON binding of `manipulation-spi`'s path-selection library (`spi.path`): the tree
walk over Jackson `JsonNode`, the RFC 6901 locator built from object member names and array indices, and `Match`
delivery. It never parses JSON (callers hand it a parsed tree); `JsonPathBinding` is the consumer-facing surface.

`JsonDomainValidation` (`@Plugin`, payload-scope, registered in the same services file as `ReadJson`/`WriteJson`;
`plugin.json.jackson2.validation`) runs business-domain checks — CEL predicates over configured paths — on JSON
members in flight: `{path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}` entries, evaluated
against the positions the entry's path selects. A resolved member (a `Payload.Tree` carrying the identity a
`SchemaResolution` + `ReadJson` head attached) is checked through `Payload#tree()` — no re-parse, no registry
call (the carried entry, when present, is coherence-checked through `CarriedJson`); an unframed member
(`Payload.Bytes`) is parsed once with the strict codec; anything else fails permanently naming the case. It never
edits a member; on failure the member never forwards. Splitting `kind:` by runtime node class,
zero/one/several match accounting, static messages only.

`JsonRedaction` (`@Plugin`, payload-scope, same registration point; `plugin.json.jackson2.redaction`; plugin type
`JsonRedaction`) masks selected positions of JSON members in flight: `{path, with}` entries, the Tier-0 selector
grammar, and the configured replacement JSON value spliced **verbatim** into every matched position — any JSON
value, including `null`; there is no coercion (JSON has no position typing). The tree is the one `ReadJson`
produced, reached through `Payload#tree()` — a member that skipped the read step (`Bytes`/`SchemaTagged`) or
carries a non-JSON identity fails permanently naming the case, and a schemaless member (no identity) is masked
the same way (the carried entry, when present, is coherence-checked through `CarriedJson`). Matched slots are mutated **in place** on the member-owned tree (the read step produced it fresh;
downstream steps are supposed to observe the mask); a member whose paths select nothing is returned
reference-identical at zero cost. The configured literal is deep-copied per matched position, so the member
never aliases the configuration. The typical use is redaction before a record leaves a trust boundary:
`$.card.number` → `"0000-0000-0000-0000"`, `$..cvv` → `"000"`.

`WriteJson` (`@Plugin`, same registration point; the plugin type name is `WriteJson`) is the write stage for
JSON members. JSON has one encoding, so v1 carries no knobs — it is the canonical re-encoder: an unframed
member is re-tagged with the shared bare codec and the boundary re-encodes it (whitespace and layout are
normalised, and an unedited unframed member no longer re-emits verbatim once this step is configured); a
framed member whose framing reports the canonical `strict` encoding transits reference-identical and re-emits
byte-for-byte. The identity rides verbatim, never retargeted; no registry is named anywhere. `Null` passes
through reference-identical; `Empty` fails permanently as for a reader; `Bytes`, pre-parse (`SchemaTagged`)
members, trees of a raw type other than `JSON` (a schemaless tree — no identity at all — is accepted) and
framed members whose re-tag path needs an id they cannot produce (a non-registry identity) fail permanently,
naming what is missing.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
configure this module's plugins by implementation name; nothing outside this repository consumes its Java types.
A third-party format plugin may depend on this module for its codec — that is the supported path (public codec
surface, conformance kit from `manipulation-spi`'s test-jar) and must stay easy. Configured payload-scope plugins:
`ReadJson` and `WriteJson` (named by plugin type `ReadJson` / `WriteJson` inside an `ApplyTo`/`Chain`, e.g.
ReadJson with `readFeatures`/`deserializationFeatures`; WriteJson with no keys), `JsonDomainValidation`
(`validations`) and `JsonRedaction` (`masks`) — their configuration surfaces are part of the Proxy User's
reference documentation.

One flavour of a format per deployment: `jackson2` is *the* Jackson 2 JSON flavour; flavours of one encoding must
never coexist on one classpath, and trees are not portable across flavours.

Javadoc is the contract.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-04 | `JsonPropertyDeletion` removes properties matching startup-compiled JSONPath; a no-match returns the same payload reference-identical. | `JsonPropertyDeletion`; `JsonPropertyDeletionTest` |
| FR-SR-07 (collaborates) | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; the loaded set fails configuration naming both classes and code sources on a duplicate (raw type, tree type) capability. | `JsonSchemaCompiler`; `manipulation-spi`'s `SchemaCompilers`; `ServiceRegistrationTest` |
| FR-SR-06 | JSON Schemas compile per `$schema` (absent → 2020-12; unrecognised → content failure); remote `$ref`s are never fetched — the loader refuses every external resource, at compile time and at validation time. | `JsonSchemaCompiler`, `JsonSchemaParser`; `JsonSchemaCompilerTest#remoteRefIsNotFetchedAtCompileTime`, `JsonSchemaParserTest#remoteRefAtValidationFailsClosedAsDataAndNeverFetches` |
| FR-PLG-05 | `JsonPatchApplication` strictly applies a startup-validated RFC 6902 patch; non-JSON input fails JSON steps permanently; a patch applied to nothing changes nothing reference-identically. | `JsonPatchApplication`, `JsonCodec#read`; `JsonPatchApplicationTest`, `JsonCodecTest` |
| FR-SPI-02 / FR-SPI-03 | `PayloadCodec`/`CodecTag` implementation: tree sharing across steps with matching tags (`(JsonCodec.class, null)`) or re-encode on mismatch — never a correctness compromise. | `JsonCodec`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| UC-1 | Mask or remove JSON properties on produce or fetch. | `JsonMaskIT`, `JsonRedactionIT` (`manipulation-it`) |
| UC-7 | Composed JSON steps on one member via `ApplyTo`/`Chain`. | `ChainTest` (`manipulation-steps`), `ApplyToBridgeFilterTest` (`manipulation-filter`) |
| NFR-DEP-03 | Codecs and SPI-visible modules are never shaded/relocated/repackaged. | `spi.payload.package-info`; this module's javadoc |

The domain-validation (`JsonDomainValidation`), redaction (`JsonRedaction`) and path-binding (`path`) parts own **no requirement IDs** — the
domain-validation umbrella (`dev/plans/2026-12-domain-validation.md`, ADR 0026/0028) cites this module (with the engine in
`manipulation-validation-check`) for the plugin, the conversion matrix and the framed/unframed modes; the
redaction umbrella (`dev/plans/2026-12-json-redaction.md`, ADR 0024/0026) cites this module for `JsonRedaction`;
do not mint IDs for check, multiplicity, masking or failure semantics here. Evidence for the as-built masking behaviour:
`JsonRedactionTest`, `JsonRedactionFramedTest`, `JsonRedactionDeadMaskTest`, and end to end (both pipeline shapes, both masked and warned-not-poisoned paths) in `JsonRedactionIT`.

Collaborates on: FR-SPI-03 (the reuse rule is exercised here), NFR-DEP-01. The framed shells and
`JsonFramedShells` are exercised by `FramedShellsTest` (and by the edit plugins' framed-member tests); they land with the framing-pipeline work
(ADR 0027) — one final class per (framing × encoding), never shaded or relocated. The shared carried-entry plumbing `CarriedJson` is
exercised by the coherence case tables in `JsonDomainValidationTest` and `JsonRedactionTest`; it landed with the redaction work
(ADR 0024). The `ReadJson` and `WriteJson`
steps own no requirement IDs — no requirement-document entry covers the read/write stages yet; they ship under
the payload-pipeline split (ADR 0029) and are listed here rather than
given a minted ID.

## Threat model

**Trusted:** the Proxy User's configuration (JSONPaths, the patch document, mapper overrides) and the classpath
plugins the Proxy User owns — the enumerated compiler included. **Untrusted:** the JSON payloads flowing through,
and the schema documents the registry serves.

| Threat | Mitigation |
|---|---|
| Hostile payload exploiting parser ambiguities (trailing garbage, dup keys, huge exponents, deep nesting, oversized tokens) | Strict parse on the shared strict mapper: `FAIL_ON_TRAILING_TOKENS`, duplicate keys rejected, UTF-8-only with optional leading BOM, floats materialised as `BigDecimal` — no silent reparse, no lossy re-encode. `StreamReadConstraints` pinned (depth 256, document 8 MiB, string 1 000 000 chars, number 1000 chars, name 50 000 chars) — violations reject the payload before it is materialised, in the codec, in the schema parser and in `ReadJson` alike |
| Unframed, schemaless JSON accepted at the pipeline head (no schema anywhere on the topic) | `ReadJson` parses on the same strict mapper and constraints — accepting the *shape* of JSON is the point; strictness is unchanged. Payloads remain hostile input end to end; a payload no format step checks is carried unvalidated, as before |
| JSONPath from config exhibiting catastrophic backtracking / evaluation blowup | JSONPaths are Proxy User-controlled (trusted); Jayway's evaluation cost is unbounded — Proxy User's responsibility; no mitigation for hostile *expressions* because there are none (only the Proxy User writes them) |
| Patch document that is not what it claims (wrong ops, bad pointers, missing members) | Validated once at startup — the six RFC 6902 operations, RFC 6901 pointer syntax, required members per op; violations fail startup naming the operation's index |
| Application-time failure midway through a patch leaving a half-patched tree visible | Patch is applied to a **copy** of the document; a failing `test`/pointer application fails the step with the operation and pointer named — the carried tree is never mutated in place |
| Codec copied into a downstream artifact (shading) | Tag identity is `Class`; a shaded duplicate silently deopts every tree-reuse check (never corruption, always slower) — documented as a hard packaging rule, not checked by the build |
| Re-encoding an attacker-shaped tree at the write stage drives allocation proportional to the tree | The tree was already materialised under the parse-side constraints — the writer walks it once, allocates once, and never re-reads bytes |
| Out-of-range array index in a JSONPath silently "succeeding" on write | `TolerantJacksonJsonNodeJsonProvider` absorbs out-of-range *writes* (documented Jayway asymmetry: read yields no-match, write would otherwise throw) — an over-reach there would hide a real edit, so it is deliberately narrow: only indices beyond the array (never legitimate operations) |
| `FeatureConfigurations` overrides used to silently disable strictness | Overrides are explicit, by fully-qualified feature enum name, at configuration time; unknown names fail configuration |
| Registry serves a hostile JSON Schema at compile time (compiler CPU/memory blowup) | Compilation happens at fetch time only, once per (id, flavor), on the client's daemon executor; a failing flavor is recorded on the entry (fail closed, other flavors unaffected); `StackOverflowError` maps to a permanent, recorded failure. Bounding compiler *CPU/memory* beyond that has **no mitigation** — accepted (compile is at most once per id+flavor per cache lifetime; classpath ownership is the Proxy User's) |
| Registry serves a hostile JSON Schema with a `pattern` keyword (regex backtracking at validation time) | No mitigation yet — accepted (#35 tracks RE2J); validation runs on the record thread |
| Registry serves a hostile JSON Schema whose combinators or recursive local `$ref`s make validation exponential | No mitigation — accepted (fail-fast bounds it only when a deployment asks for one problem) |
| `uniqueItems` evaluated via hash codes on the payload tree | Accepted — hash-based evaluation; a hostile payload makes it slow, not wrong |
| Peak validator memory/CPU during a single validation (annotations, candidate instances) | `StreamReadConstraints` bound the input; fail-fast (`maxProblems: 1`, the default) bounds the work; the pre-truncation problem list is not preallocated to its cap. Beyond that — **no mitigation**; residual accepted |
| Problem list exceeds `maxProblems` before truncation | Problems are sorted by `(locator, code)` then truncated to `maxProblems` (≤ `MAX_PROBLEMS = 10`); the retention cap is real, the validator's transient allocation is not bounded — **no mitigation** |
| Failure message leaks payload content into logs or `recordErrors` | Problem messages are **synthesized** — keyword + static description ("violates '<keyword>'") — never the validator's message text (networknt's bundle embeds payload values and property names). RFC 6901 `locator` carries property names (never values) — the documented residual, bounded and escaped |
| Locator/property-name leakage via RFC 6901 paths | Property names are schema-stable names in well-formed payloads; dynamic PII-keyed maps are the pathological case — accepted and documented; bounded (256) and escaped, never redacted |
| Registry-served schema with a remote `$ref` makes the proxy fetch internal URLs (SSRF) | The default loader refuses **every** external resource, at compile time and at validation time — zero outbound requests ever; a remote ref fails as data (`"schema"` problem), pinned by the remote-ref tests |
| Record bytes cause a permanent validation failure | By design — a business-rule violation fails the member; `onError` policy governs |
| Expression-engine abuse (ReDoS, runaway evaluation) | RE2-backed regex in `matches`; no recursion; comprehensions bounded by real collection sizes; 1024 walk depth; 4 KiB source cap per sub-check |
| Payload content leaks into logs/`recordErrors` | Static messages only — the sub-check's configured `message`, verbatim; locator bounded (256, escaped); never payload bytes in any message |
| Uncovered checks under a pinning schema slip through silently | **Best-effort warning, never an error** (JSON has no exhaustiveness): the artifact logs a warning naming the entry; `minMatches: 1` is the only hard presence guard |
| A configured mask whose path no position in the schema can ever match leaks the value it exists to destroy | **Best-effort warning, never an error**: framed members trigger one WARN per schema id per plugin instance, naming the entry and the schema id (`JsonRedaction` + `JsonSchemaEnumeration`); schemaless members carry no schema document and are never analysed; every undecidable construct over-approximates to candidate, so a live mask is never flagged; the record is never failed and the artifact is never poisoned |
| A redaction mask edits the member-owned tree in place while a sibling step still references it | The tree is produced fresh by `ReadJson` for this member and owned by it — nothing else references it; a failure mid-walk aborts the member, which is never forwarded, so a half-mutated tree is never observable; matched-vs-untouched slots are spliced in place deliberately (downstream steps are supposed to observe the mask); sibling positions of one mask never alias (the configured literal is deep-copied per matched position) |
| Masking failure leaks payload content into logs or `recordErrors` | Failure messages are static plus the configured path; no values, no replacement fragments, ever — and masking cannot fail on content (there is no value to reject) |

**Not a boundary:** this module trusts its configuration completely — a malicious Proxy User can exfiltrate values
into headers (there is no exfiltration channel here without one); the Proxy User is trusted to configure the
pipeline. A mask no position in the carried framed schema can ever match logs a best-effort warning (once per
schema id); a schemaless pipeline has no schema document to consult, so nothing fires there — `minMatches: 1`
and the Proxy User's own tests are the guards in that shape.

## Architecture and decisions

- **Dependency direction.** This module → `manipulation-spi` (`spi.path` — the grammar; plugin-facing), `manipulation-validation-check`,
  `manipulation-registry-confluent`, `manipulation-spi` (never the reverse — nothing may depend on the plugins).
- **Tree-carried, not bytes-carried, payloads.** Trees flow between JSON steps without re-parsing; bytes are the
  seam only at the edges. Encoding happens at most once, at the first `bytes()` call.
- **Reference identity is "unchanged".** No-match paths return the same payload object; the pipeline decides on
  reference identity.
- **Jackson 2, deliberately.** Aligned with the rest of the stack (proxy, Jackson BOM); a `-jackson3` flavour
  would be a separate module and never a co-installed one.
- **Reference implementation of the flavour convention.** `manipulation-format-<format>-<flavour>`, codec +
  co-located manipulations in one module, each transformation in its own package within the module
  (`propertydeletion`, `patchapplication`); the codec and the shared mapper machinery (`FeatureConfigurations`) stay
  in the shared root package. Third-party format plugins may depend on this module for the
  codec — that supported path is unaffected by the layout.
- **The compiler's artifact is the parser.** `JsonSchemaParser` — compiled once per (id, flavor) at fetch
  time — is one object owning strict parse and schema check, a `PayloadParser<JsonNode>`. Locators are the
  validator's RFC 6901 paths (the root is the empty string), opaque to the pipeline; messages are synthesized
  from the failing keyword; problems are sorted by `(locator, code)` and truncated to `maxProblems`;
  `maxProblems: 1` (the default) asks the validator to fail fast. Non-conformance is data — the artifact
  never throws for a bad payload and never returns `Clear`.
- **One strict mapper, shared.** Codec and parser sit on the same pinned `StreamReadConstraints` factory and
  the same `FAIL_ON_TRAILING_TOKENS` / `FAIL_ON_READING_DUP_TREE_KEY` / `USE_BIG_DECIMAL_FOR_FLOATS` recipe,
  so the parse rules cannot drift between "decode for the pipeline" and "decode to check". Proxy User feature
  overrides ride the codec path only — the parser is wiring-neutral.
- **Features are configuration, not code.** `FeatureConfigurations` applies Proxy User mapper overrides on top
  of the strict defaults, validated at startup.
- **RFC 6902 patch validated once, applied to a copy.** Startup validation is the gate; run time is strict and
  atomic over a copy.
- **The output `Tree` carries the shell for the member's framing.** An in-band member is tagged with the
  Confluent shell (family inferred from the framing prefix — `ConfluentFraming.HEADER_BYTES` after a `0x00`
  magic byte; any other in-band shape fails permanently naming it), an out-of-band (header) member with the
  header shell for the descriptor's `header()`/`idBytes()`, and an unframed member with the bare codec —
  `(JsonCodec.class, null)` — so unframed members stay tag-compatible with every JSON step downstream. The
  original member bytes (framing included) are retained, so an unedited member re-emits byte-identically with no
  re-encode; the identity triple rides the tree exactly as it rode the input. The validating artifact is never
  read by `ReadJson` — validation belongs to `SchemaValidation` — and a schemaless member is parsed on the same
  strict mapper (`ReadJsonTest#aSchemalessMemberIsParsedExactlyOnceAcrossSteps`).
- **The edit plugins are re-tags, never retargets either — framing and identity survive an edit.** `JsonPropertyDeletion` and `JsonPatchApplication` read the carried tree through `Payload#tree()` (no re-parse when the member is a JSON tree) and, when they change it, re-tag the edited tree with the member's own framing shell (`JsonFramedShells#retagShell`) — the member goes back out framed with the carried id and the identity triple verbatim; an unframed member is re-tagged with the bare codec (tag-equal to the reader's). A member whose carried raw type is not JSON fails permanently naming the raw type.
- **`JsonRedaction` is the removal sibling's replace-with-stand-in counterpart — without a copy.** Matched slots are mutated in place on the read step's fresh, member-owned tree; the configured `{path, with}` replacement is spliced verbatim (no coercion — JSON has no position typing; a JSON `null` literal is a present replacement splicing JSON null anywhere). There is no admissibility gate and no `treeType`/`encoding` key — JSON has one encoding and one flavour, and conformance is the previous step's job. The carried entry is optional but coherence-checked when present (identity vs entry vs raw type; the shared `CarriedJson` helper). A member that skipped the read step (`Bytes`, `SchemaTagged`) fails permanently naming `ReadJson`; a schemaless `Tree` is masked the same way. In-place mutation is a deliberate departure from the edit plugins' `deepCopy` rule — a mask, not a patch: the tree is member-owned, and downstream steps in the pipeline are supposed to observe the mask; the replacement literal is deep-copied per matched position so nothing aliases the configuration. The departure is documented here and in the class Javadoc.
- **`CarriedJson` is the shared carried-entry plumbing, factored once.** Both payload-scope JSON plugins (`JsonDomainValidation`, `JsonRedaction`) reach the carried entry through `CarriedJson#carriedEntry` — the case-split on the resolved schema (a foreign resolved object fails permanently), the identity/entry coherence checks and the raw-type check — so the two cannot drift apart; a member carrying no identity (a schemaless pipeline) is not a defect. Failure messages are static plus a bounded raw-type token; never payload content. Factored from `JsonDomainValidation`'s inline copy once a second consumer appeared — the `CarriedAvro` precedent. Its `CarriedJson#singleJsonArtifact` is likewise the shared lookup for the one-JSON-artifact case both framed-mode warnings use.
- **`JsonSchemaEnumeration` is the dead-mask analysis — best-effort, over-approximating, schema-document-based.** A selector that enumerates zero candidate positions against the schema document the artifact compiled (`JsonSchemaParser#schemaDocument()`) cannot match any record under it — the mask would exist to destroy a value it never sees; `JsonRedaction` logs one WARN per schema id per plugin instance (bounded LRU, 256), naming the entry and the id. Never an error, never poisoning, never per-record, because JSON Schema is an open world: every undecidable construct (open objects, remote/unresolvable `$ref`s, `not`, uncompilable `patternProperties`, exhausted caps) over-approximates to *candidate* — a live mask is never flagged, and the truly silent case is the closed-schema dead path, exactly what the warning exists to surface. `SchemaDocuments` carries the raw-document primitives both analyses share (the `type`/`enum`/`const` pinning, local-`$ref` resolution, the `additionalProperties`/`unevaluatedProperties` rest-selection), so `PinnedTypes` and the enumeration classify identically; schemaless members are never analysed and an analysis failure degrades to `LOG.debug` with the member masked regardless.
- **The writer is a re-tag, never a retarget — and v1 is the canonical encoder.** `WriteJson` builds the writer
  for the member's framing and re-tags the carried tree with it; the identity triple rides verbatim and no
  registry is named anywhere. JSON has one encoding (`strict`), which every framing descriptor reports — an
  observable, equal encoding, so framed members transit reference-identical. An unframed member's carried
  encoding is not observable; it is always re-tagged with the shared bare codec (tag-equal to the reader's, so
  no downstream step re-parses), the boundary re-encodes once (whitespace and layout normalise), and the
  retained original is dropped deliberately — keeping it would serve bytes of a layout the writer does not
  produce. Configuring `WriteJson` is opt-in; an unconfigured boundary is the verbatim path.

## Using it

Read the package documentation — it carries the caller contract (tag identity, no-change signal, strict parse,
overrides). Typical wiring: `ApplyTo` → `ReadJson` → `JsonPropertyDeletion` / `JsonPatchApplication` / `JsonRedaction`, or inside a
`Chain` (schemaless, at the head, or behind `SchemaResolution` for a schemaful topic); `WriteJson` slots in
after the operating steps when a canonical re-encode at a chosen point is wanted (an unconfigured boundary is
the verbatim path); see [manipulation-docs/proxy-user-reference.adoc#steps](../../manipulation-docs/proxy-user-reference.adoc#steps) and
[manipulation-docs/plugin-developer-guide.adoc](../../manipulation-docs/plugin-developer-guide.adoc) (zero-marshalling, codec use). The
`JsonSchemaCompiler` is wired through the registry's named service — its artifact parses and checks
registry-framed members in payload-scope validation; see `manipulation-spi`. To prove a codec:
run `PayloadCodecConformanceTest` from `manipulation-spi`'s test-jar.

## See also

- [manipulation-docs/plugin-developer-guide.adoc](../../manipulation-docs/plugin-developer-guide.adoc) — codec development and the zero-marshalling rule
- [manipulation-docs/proxy-user-reference.adoc](../../manipulation-docs/proxy-user-reference.adoc) — Proxy User configuration
- `manipulation-spi` — `PayloadCodec`, `CodecTag`, the conformance kit; the schema model this module's compiler implements
- `manipulation-registry-confluent` — the wire framing and the registry client
- `manipulation-spi` (`manipulation.spi.path`) — the selector grammar the `.path` binding executes
- `manipulation-validation-check` — the check engine `JsonDomainValidation` runs
- `manipulation-steps` — `ApplyTo`/`Chain`, under which this module's plugins are typically nested
