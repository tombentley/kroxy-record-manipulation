# manipulation-format-avro-generic

The Avro (generic datum tree) format module for the schema registry: the built-in compiler for `AVRO` documents
and its strict `PayloadParser<Object>` artifact — the pre-flight walk and the materialising read — `ReadAvro`,
the Avro arm of the payload pipeline's read stage, and `WriteAvro`, the Avro arm of the write stage. Also home
of the Avro path binding (`plugin.avro.generic.path`, incl. the `AvroSchemaEnumeration` type-graph walk), the
`AvroDomainValidation` domain-validation plugin (`plugin.avro.generic.validation`) and the `AvroRedaction` masking
plugin (`plugin.avro.generic.redaction`). A library and six plugins — the compiler is discovered by the proxy
runtime; the reader, the writer, `AvroDomainValidation` and `AvroRedaction` are configured by the Proxy User.

## What this module does

`AvroSchemaCompiler` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompiler`)
compiles a registry-served `AVRO` schema document into a compiled artifact at fetch time. Its artifact is
`AvroSchemaParser`, one object owning parse and check — a `PayloadParser<Object>` consumed by the pipeline as a
payload-scope step's head, exposing the compiled `Schema` for the codec plan. The parse is two passes: an
allocation-free pre-flight walk bounded by an item budget and a nesting cap (on by default), then a
materialising read bounded by the walk. For a caller that carries the datum already (a pipeline that decoded it
once at its head), `AvroSchemaParser#validate(Object, ParseOptions)` checks the tree structurally — no re-read,
no re-decode. The raw type (`AVRO`) and the tree token (`avro-generic`) are stable.

`ReadAvro` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService`;
the plugin type name is `ReadAvro`) is the read stage for Avro members. It requires a member a resolving step
has already seen — a `Payload.SchemaTagged` of raw type `AVRO` with the compiled entry riding it — decodes the
member exactly once (binary: through the bounded validating artifact read, the pre-flight walk always on and
`avroMaxDecodedItems` bounding declared array/map elements, default 1 000 000, `0` disables; Avro JSON: through
Avro's own `jsonDecoder`, for which no item-count bound exists), and produces a `Payload.Tree` tagged with the
shell for the member's framing, retaining the original member bytes verbatim so an unedited member re-emits
byte-identically. The wire encoding is a reader concern (`encoding: binary` default | `json`); validation is not
this step's job. `Null` passes through reference-identical; `Empty`, `Bytes`, foreign raw types and id-only
members fail permanently, the first naming the zero-byte rule and the others naming what is missing.

`WriteAvro` (`@Plugin`, same registration point; the plugin type name is `WriteAvro`) is the write stage for
Avro members. It re-tags the tree an AVRO member was read into with the writer codec selected by its
configuration — `encoding: binary` (the default) or `json` (`WriteAvro{encoding: json}` is the Avro binary→Avro-JSON
encoding migration, id unchanged) — never retargeting the identity: the id, raw type and entry ride verbatim.
The re-tag preserves the member's framing (an in-band member re-frames magic-byte-first; a header-framed member
keeps its header descriptor and width), so the boundary re-emits the framing exactly as for a member this step
never saw; an unframed member is always re-tagged (its carried encoding is not observable) and the boundary
re-encodes at most once. Where the carried encoding can be observed (a framed member) and already equals the
configured one, the member transits reference-identical and its retained original bytes re-emit verbatim. It
touches no registry; `ReadAvro` must have run first. `Null` passes through reference-identical; `Empty`,
`Bytes`, pre-parse (`SchemaTagged`) members, foreign raw types and id-only members fail permanently, the first
naming the zero-byte rule and the others naming what is missing.

Also in it: the codecs. `AvroGenericCodec` (Avro binary, framing-free) and `AvroJsonCodec` (Avro JSON) —
the inner encodings the framed shells wrap — and the shells themselves, one final class per
(framing × encoding): `ConfluentAvroGenericCodec`, `HeaderAvroGenericCodec`, `ConfluentAvroJsonCodec`,
`HeaderAvroJsonCodec` — tagged `(ShellClass, id)`, schema-scoped, never shaded or relocated — plus
`AvroFramedShells`, the family × encoding → shell selector, and `CarriedAvro` — the carried-entry plumbing the payload-scope plugins consume (carried AVRO entry coherence checks, flavor selection, the admissibility gate and the shell re-tag for rewritten trees). Framing primitives live in
`manipulation-registry-confluent`; registry access is the compiler's business and it fetches nothing;
validation for other formats is not here.

The `path` subpackage (`plugin.avro.generic.path`) is the Avro binding of `manipulation-spi`'s path-selection library (`spi.path`): the
schema-context walk over Avro generic trees, the RFC 6901 locator built from record field names, map keys and
array indices, `Match` delivery with the position pinned to the Avro `Schema`, and the schema-enumeration mode
(`AvroSchemaEnumeration`) that decides — from the type graph alone — whether a selector can ever select a
position (the engine behind zero-candidate poisoning). It depends on `manipulation-spi` (`spi.path`) and
`org.apache.avro:avro` only.

`AvroDomainValidation` (`@Plugin`, payload-scope; `plugin.avro.generic.validation`) runs business-domain checks — CEL
predicates over configured paths — on resolved Avro members, behind a `SchemaResolution` (+ `ReadAvro`) head:
`{path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}` entries evaluated over the selected
positions, compiled per `(schemaId, flavor)` artifact, poison verdicts for zero-candidate or under-covered
entries. The carried entry is authoritative; the step performs no registry I/O and never edits the member.

`AvroRedaction` (`@Plugin`, payload-scope; `plugin.avro.generic.redaction`) rewrites the values at selected positions of
resolved Avro members in flight: `{path, with | withBase64}` entries spliced per position schema; a member whose
paths select nothing is returned reference-identical; a selector that enumerates zero candidate positions poisons
the artifact at first use. It never re-parses and never talks to a registry; the carried entry is authoritative.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Two plugin
registrations: the compiler is an enumerated plugin (`SchemaCompiler` plugin type) the proxy's registry discovers
at startup (unconfigured, it runs as-is on its built-in defaults); `ReadAvro` and `WriteAvro` are **configured**
payload-scope plugins — the Proxy User names them by plugin type `ReadAvro` / `WriteAvro` inside an
`ApplyTo`/`Chain` (e.g. ReadAvro with `encoding` and `avroMaxDecodedItems`, WriteAvro with `encoding`), and their
configuration surfaces are part of the Proxy User's reference documentation.
Javadoc is the contract — read the package documentation.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-07 (collaborates) | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; the loaded set fails configuration naming both classes and code sources on a duplicate (raw type, tree type) capability, and on a shared tree-type token from different classes. | `AvroSchemaCompiler`; `manipulation-spi`'s `SchemaCompilers`; `ServiceRegistrationTest` |
| FR-SR-06-adjacent | An `AVRO` payload is decode-walked with an allocation-free decoder before anything materialises: it must decode to exhaustion (trailing garbage is a conformance failure), may not declare more array/map elements than the bound (default 1 000 000; `0` disables), and may not nest deeper than 1024 levels — a tiny payload declaring unbounded repetitions is rejected before any allocation exists. The materialising read is bounded by the walk. `ReadAvro` (binary path) always decodes through this artifact with the walk on. The Avro JSON encoding carries no item-count bound — declared repetitions there drive materialisation directly; see the threat model. | `AvroSchemaParser`; `AvroSchemaParserTest#attackerDeclaredOverBudgetPayload…`, `#nestingPastMaxDepthIsRejectedTheSameWay`; `ReadAvro` (binary path); `ReadAvroTest#aBinaryMemberDeclaringMoreItemsThanTheBoundFailsAsConformance`, `#theDeclaredItemsBoundCanBeDisabled` |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — Avro's `Schema.Parser` makes no network or filesystem access; remote schema references (Confluent's `references` feature) fail compilation as content failures. | `AvroSchemaCompiler` javadoc |

The domain-validation (`AvroDomainValidation`), masking (`AvroRedaction`) and path-binding (`path`) parts own **no
requirement IDs** — the domain-validation umbrella and its Avro companion, and the masking work, specify these
through the class Javadoc and the owning plans; do not mint IDs for check, multiplicity, coercion or failure
semantics here. Zero-candidate **poisoning policy** is the consuming plugin's, never the binding's.

Collaborates on: FR-SR-05/06 (the validation steps consume the artifact), NFR-DEP-01. The codecs and shells are
exercised by `AvroFramedShellsTest` — one final class per (framing × encoding), tagged `(ShellClass, id)`, carrying the `Framing` descriptor the
record-scope bridge consults at the write-back (out-of-band family: the id header is rewritten when the carried
id changed, or left absent if a step removed it). The `ReadAvro` and `WriteAvro` steps themselves own no requirement IDs — no
requirement-document entry covers the read/write stages yet; they ship under the payload-pipeline split (see
`dev/plans/2026-12-payload-pipeline-split.md`) and are listed here rather than given a minted ID.

## Threat model

**Trusted:** the Proxy User (classpath ownership) and the proxy runtime. **Untrusted:** the schema registry —
every schema document and response byte is hostile until parsed — and the records flowing through.

| Threat | Mitigation |
|---|---|
| Hostile schema document at compile time (pathological recursion, giant documents) | Compilation happens at fetch time only, once per (id, flavor), on the client's daemon executor; a failing flavor is recorded on the entry (fail closed, other flavors unaffected); the schema parser's own nesting constraint and JDK stack depth bound recursion. Bounding compile-time *CPU/memory* beyond that has **no mitigation** — accepted (compile is at most once per id+flavor per cache lifetime; classpath ownership is the Proxy User's) |
| Attacker-declared array/map repetition ("items": null bombs) driving heap allocation | `AvroSchemaParser` pass (a) walks with an allocation-free decoder and an `ItemBudget` before pass (b) allocates anything — the bound rejects first (`avro.maxDeclaredItems`, default 1 000 000, `0` disables); `MAX_AVRO_DEPTH` (1024) caps nesting |
| Unbounded nesting driving stack exhaustion | `MAX_AVRO_DEPTH` (1024) in the walk; the schema parser's own nesting constraint bounds text-parsed documents; `StackOverflowError` maps to a static problem on the record path and to a permanent, recorded per-flavor failure at fetch time |
| Trailing garbage smuggled past a partial decoder | The decode must consume the buffer exactly — leftover bytes are a `trailing-garbage` problem, checked with the walk on **and** off |
| Attacker-declared repetitions in **Avro JSON** mode driving heap allocation (`avroMaxDecodedItems` cannot apply — the JSON encoding has no block-count prefix to bound) | **No mitigation** — values are materialised as the `jsonDecoder` encounters them; the bound protects the binary encoding only. Accepted: Avro JSON is an opt-in reader configuration (`encoding: json`), the default is `binary`, and heap is the ultimate backstop. Deployments reading untrusted Avro JSON should re-frame to binary at the edge or refuse the topic |
| Re-encoding an attacker-shaped tree at the write stage drives allocation proportional to the tree | The tree was already materialised under the read-side bounds (walk-capped binary, or the strict JSON constraints) — the writer walks it once, allocates once, and never touches bytes it did not validate |
| Decoder/validator text embedding lifted payload bytes in failure messages | Message content is **static** — `"payload failed to decode"`, the `trailing byte(s)` count, and `violates '<code>'` (tree path) — never `e.getMessage()` from Avro's decoder or reader; codes are tokens (`decode`, `trailing-garbage`, `type`, `enum`, `union`), locators stay `/`; the residual RFC 6901-style leak class does not apply here |
| Credentials | HTTP Basic to the configured registry host only, plaintext in config — *no mitigation beyond file permissions*; TLS via JVM `javax.net.ssl.*` properties |
| Record bytes cause a permanent validation failure | By design — a business-rule violation fails the member; `onError` policy governs |
| Expression-engine abuse (ReDoS, runaway evaluation) | RE2-backed regex in `matches`; no recursion; 4 KiB source cap per sub-check; 1024 walk depth |
| Payload content leaks into logs/`recordErrors` | Static messages only — the sub-check's configured `message`, verbatim; locator bounded (256, escaped); never payload bytes |
| Hostile configuration (dead selectors, under-covered unions) | Zero-candidate or under-covered entries **poison the artifact** at first use: permanent failure naming entry + schema id; every record under that artifact fails identically; `kind: any` is the only opt-out (logged per artifact build) |
| Partial masking on failure | A member whose masking threw is never forwarded; earlier splices in the same walk die with it |
| Non-conformant payload | The admissibility gate re-checks the carried datum (the same tree-typed check `SchemaValidation` runs) before any position is walked |

**Not a boundary:** a *valid* attacker-chosen schema is a valid schema. Classpath ownership is the project's
top-level accepted risk (a lone third-party compiler replaces the shipped one for its flavor — logged at startup,
duplicate capabilities fail configuration).

## Architecture and decisions

- **The artifact is the parser — one object owns both passes and the tree check.** `AvroSchemaParser` — compiled once per (id,
  flavor) at fetch time, stateless per call — is a `PayloadParser<Object>`; the payload-scope validation plugin consumes it
  as the artifact that checks the carried datum, and the codec plan consumes
  `AvroSchemaParser.schema()`. Validation *is* parsing; there is no separate conformance class. For a caller holding
  the materialised datum, `validate(Object, ParseOptions)` runs the structural counterpart of the materialising
  read — record fields by position from any `IndexedRecord`, unions resolved via Avro's own
  `GenericData#resolveUnion` (exact-class primitive table, then fullnames), enum symbols within the schema's
  symbols, fixed bytes of exactly `fixedSize`, `int` fields holding an integral Number within int32 (stricter than
  the writer's silent wrap) — locators stay `/`, codes are `type`/`enum`/`union`, never decoder text. It consults
  no format limits: the tree is already materialised, so there is nothing to bound.
- **Two passes, deliberately.** Pass (a), the pre-flight walk, is allocation-free — values are walked and
  discarded, bounded by `avro.maxDeclaredItems` (default 1 000 000) and `MAX_AVRO_DEPTH` (1024) — so nothing
  downstream can allocate proportionally to declared repetition counts. Pass (b) materialises the datum tree,
  bounded by (a). The double-decode cost is accepted; a fused single-pass budgeted `DatumReader` is a filed
  follow-up. Locators stay `/` (a path-tracking locator is a follow-up).
- **The walk's toggle is an OOM opt-out, not a feature.** `formatLimits["avro.preFlightWalk"]` — absent or any
  non-zero value (including the default) means on; `0` turns it off. With the walk off, the budget guarantee is
  silently lost — reader errors become `decode` problems and declared bombs are bounded only by the heap. The
  toggle exists for trusted, profiled deployments, never per-record; the wiring surfaces as
  `AvroSchemaCompilerConfig.preFlightWalk` (absent ⇒ on, unconditionally; `false` is the only off switch), and
  the consuming steps translate it to `formatLimits` at configure time — `ReadAvro` always passes `1` (binary),
  so the bound is unconditional on the read stage. The artifact is wiring-neutral and shared per
  (id, flavor); nothing reaches it except through `ParseOptions`.
- **`formatLimitKeys()` declares what the artifact honours** — `avro.maxDeclaredItems`, `avro.preFlightWalk`;
  keys are matched at configure time against the pipeline's limits.
- **Dependency direction:** format → schema-model, format → framing (the shells compose the framing
  primitives), format → `manipulation-spi` (`spi.path` — the grammar) and format → `manipulation-validation-check`; framing never
  depends on format — no cycles. Plugins never depend on `manipulation-filter` (enforced by the aggregator's
  W1/W2 rules). The reader depends on nothing in-repo beyond those and the SPI.
- **The wire encoding is a reader concern, configured on the reader, never on the resolver.** `ReadAvro{encoding}`
  — `binary` (default, bounded artifact read, walk always on) or `json` (Avro's `jsonDecoder`). A resolver
  attaches identity; what the bytes *are* is known only where they are read. A configured encoding that does not
  match the bytes on the wire fails as ordinary non-conformance, permanently.
- **The output `Tree` carries the shell for the member's framing.** An in-band member is tagged with the
  Confluent shell (family inferred from the framing prefix — `ConfluentFraming.HEADER_BYTES` after a `0x00`
  magic byte; any other in-band shape fails permanently naming it), an out-of-band (header) member with the
  header shell for the descriptor's `header()`/`idBytes()`, and an unframed member with the framing-free inner
  codec. The original member bytes (framing included) are retained, so an unedited member re-emits
  byte-identically with no re-encode. The identity triple rides the tree exactly as it rode the input; tag
  equality is what makes one parse per member hold across the whole chain (`ReadAvroTest#aFramedAvroMemberIsParsedExactlyOnceAcrossSteps`).
- **The writer re-tags, it never retargets.** `WriteAvro` builds the writer shell from the member's framing
  descriptor and the plugin's `encoding` — the carried (id, entry) ride verbatim, and the shell class matches
  the family, so the boundary re-frames exactly as the reader's shell would. A framed member whose observable
  encoding equals the configured one transits reference-identical; an unframed member is always re-tagged
  (its carried encoding is not observable) and its retained original is dropped, because keeping it would
  serve bytes of the wrong encoding for a configured change. The writer touches no registry — the identity
  needs one only for a framed shell's tag key (a signed int32 content id); an unframed member carries no
  registry-typed obligation at all.
- **Configuration is trusted; configuration is also fail-closed.** `avroMaxDecodedItems` with `encoding: json`
  fails configuration (no bound exists to apply); a negative bound fails configuration; encoding tokens are
  matched case-insensitively and anything else fails configuration.
- **Compiled-schema identity is the tree token.** `TreeType.AvroGeneric` (`avro-generic`); the parametric
  `AvroSpecific` token exists for wired deployments and is not config-selectable.
- **Failure mapping is static.** `RuntimeException | IOException | StackOverflowError` from either parse pass
  maps to `("decode", "/", "payload failed to decode")`; trailing bytes map to `("trailing-garbage", "/", "<n> trailing
  byte(s)")`, with the walk on and off. On the tree path, any escaping `RuntimeException | StackOverflowError`
  maps to one static `("type", "/", "violates 'type'")`, and depth past `MAX_AVRO_DEPTH` (1024) fails the datum the
  same way — codes on the tree path are `type`, `enum`, `union`. Enum ordinals and union indices are bounds-compared as `long` (Avro's own
  `readInt`/`readIndex` wrap a `long` into an `int` — the wrap would pass a forged huge value). A bare
  `"null"`-typed schema parses zero bytes to a null datum, which `Result.Value` cannot carry — it fails closed as a
  static `decode` problem rather than throwing across the parse boundary. Never `Clear`.

## Using it

Declare a normal-scope dependency on this module (it is co-installed with deployments that handle Avro). The
`ReadAvro` payload-scope plugin (plugin type name `ReadAvro`) is configured inside an `ApplyTo`/`Chain` after a
resolving step — e.g. `SchemaResolution` (manipulation-frame) → `ReadAvro` → operating steps; `WriteAvro`
(plugin type name `WriteAvro`) slots in after the operating steps when an encoding migration is wanted —
`WriteAvro{encoding: json}` migrates Avro binary to Avro JSON, id unchanged. An unconfigured boundary encodes
via the carried codec and an unedited member ships its original bytes verbatim — no terminal write step is
required. The framed demo configurations show the shapes. The compiler is an enumerated plugin needing no
configuration. The javadoc — `AvroSchemaCompiler`, `AvroSchemaParser`, `ReadAvro`, `WriteAvro`, and the package
documentation — is the contract.

## See also

- `manipulation-spi` — `SchemaCompiler`, `SchemaEntry`, `SchemaCompilers`, the failure types
- `manipulation-registry-confluent` — the wire framing and the registry client
- `manipulation-plugins/manipulation-frame` (`manipulation-frame`) — `SchemaResolution`, the resolving head whose `SchemaTagged` members `ReadAvro` decodes
- `manipulation-plugins/manipulation-format-json-jackson2` — the sibling format module (JSON)
- `manipulation-spi` (`manipulation.spi.path`) — the selector grammar the `.path` binding executes
- `manipulation-validation-check` — the check engine `AvroDomainValidation` runs
- `manipulation-steps` — `ApplyTo`/`Chain`, under which this module's plugins are typically nested
- [manipulation-docs/proxy-user-reference.adoc](../../manipulation-docs/proxy-user-reference.adoc) — the enforcer section
