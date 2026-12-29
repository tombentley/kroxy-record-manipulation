# manipulation-format-avro-generic

The Avro (generic datum tree) format module for the schema registry: the built-in compiler for `AVRO` documents
and its strict `PayloadParser<Object>` artifact — the pre-flight walk and the materialising read. A library — the
compiler is a plugin discovered by the proxy runtime.

## What this module does

`AvroSchemaCompiler` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler`)
compiles a registry-served `AVRO` schema document into a compiled artifact at fetch time. Its artifact is
`AvroSchemaParser`, one object owning parse and check — a `PayloadParser<Object>` consumed by the pipeline as a
payload-scope step's head, exposing the compiled `Schema` for the codec plan. The parse is two passes: an
allocation-free pre-flight walk bounded by an item budget and a nesting cap (on by default), then a
materialising read bounded by the walk. For a caller that carries the datum already (a pipeline that decoded it
once at its head), `AvroSchemaParser#validate(Object, ParseOptions)` checks the tree structurally — no re-read,
no re-decode. The raw type (`AVRO`) and the tree token (`avro-generic`) are stable.

Also in it: the codecs. `AvroGenericCodec` (Avro binary, framing-free) and `AvroJsonCodec` (Avro JSON) —
the inner encodings the framed shells wrap — and the shells themselves, one final class per
(framing × encoding): `ConfluentAvroGenericCodec`, `HeaderAvroGenericCodec`, `ConfluentAvroJsonCodec`,
`HeaderAvroJsonCodec` — tagged `(ShellClass, id)`, schema-scoped, never shaded or relocated — plus
`AvroFramedShells`, the family × encoding → shell selector. Framing primitives live in
`manipulation-framing-confluent`; registry access is the compiler's business and it fetches nothing;
validation for other formats is not here.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
do not configure anything here directly: the compiler is an enumerated plugin (`SchemaCompiler` plugin type) that
the proxy's registry discovers at startup; being unconfigured, it runs as-is on its built-in defaults. Javadoc is
the contract — read the package documentation.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-07 (collaborates) | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; the loaded set fails configuration naming both classes and code sources on a duplicate (raw type, tree type) capability, and on a shared tree-type token from different classes. | `AvroSchemaCompiler`; `manipulation-schema-model`'s `SchemaCompilers`; `ServiceRegistrationTest` |
| FR-SR-06-adjacent | An `AVRO` payload is decode-walked with an allocation-free decoder before anything materialises: it must decode to exhaustion (trailing garbage is a conformance failure), may not declare more array/map elements than the bound (default 1 000 000; `0` disables), and may not nest deeper than 1024 levels — a tiny payload declaring unbounded repetitions is rejected before any allocation exists. The materialising read is bounded by the walk. | `AvroSchemaParser`; `AvroSchemaParserTest#attackerDeclaredOverBudgetPayload…`, `#nestingPastMaxDepthIsRejectedTheSameWay` |
| NFR-SEC-01 (collaborates) | Compilers perform no I/O and resolve nothing outside the supplied schema document — Avro's `Schema.Parser` makes no network or filesystem access; remote schema references (Confluent's `references` feature) fail compilation as content failures. | `AvroSchemaCompiler` javadoc |

Collaborates on: FR-SR-05/06 (the enforcer consumes the artifact), NFR-DEP-01. The codecs and shells are
exercised by `AvroFramedShellsTest`; they land with the framing-pipeline work (ADR 0027) — the shells are
one final class per (framing × encoding), tagged `(ShellClass, id)`, and carry the `Framing` descriptor the
record-scope bridge consults at the write-back (out-of-band family: the id header is rewritten when the carried
id changed, or left absent if a step removed it).

## Threat model

**Trusted:** the Proxy User (classpath ownership) and the proxy runtime. **Untrusted:** the schema registry —
every schema document and response byte is hostile until parsed — and the records flowing through.

| Threat | Mitigation |
|---|---|
| Hostile schema document at compile time (pathological recursion, giant documents) | Compilation happens at fetch time only, once per (id, flavor), on the client's daemon executor; a failing flavor is recorded on the entry (fail closed, other flavors unaffected); the schema parser's own nesting constraint and JDK stack depth bound recursion. Bounding compile-time *CPU/memory* beyond that has **no mitigation** — accepted (compile is at most once per id+flavor per cache lifetime; classpath ownership is the Proxy User's) |
| Attacker-declared array/map repetition ("items": null bombs) driving heap allocation | `AvroSchemaParser` pass (a) walks with an allocation-free decoder and an `ItemBudget` before pass (b) allocates anything — the bound rejects first (`avro.maxDeclaredItems`, default 1 000 000, `0` disables); `MAX_AVRO_DEPTH` (1024) caps nesting |
| Unbounded nesting driving stack exhaustion | `MAX_AVRO_DEPTH` (1024) in the walk; the schema parser's own nesting constraint bounds text-parsed documents; `StackOverflowError` maps to a static problem on the record path and to a permanent, recorded per-flavor failure at fetch time |
| Trailing garbage smuggled past a partial decoder | The decode must consume the buffer exactly — leftover bytes are a `trailing-garbage` problem, checked with the walk on **and** off |
| Decoder/validator text embedding lifted payload bytes in failure messages | Message content is **static** — `"payload failed to decode"`, the `trailing byte(s)` count, and `violates '<code>'` (tree path) — never `e.getMessage()` from Avro's decoder or reader; codes are tokens (`decode`, `trailing-garbage`, `type`, `enum`, `union`), locators stay `/`; the residual RFC 6901-style leak class does not apply here |
| Credentials | HTTP Basic to the configured registry host only, plaintext in config — *no mitigation beyond file permissions*; TLS via JVM `javax.net.ssl.*` properties |

**Not a boundary:** a *valid* attacker-chosen schema is a valid schema. Classpath ownership is the project's
top-level accepted risk (a lone third-party compiler replaces the shipped one for its flavor — logged at startup,
duplicate capabilities fail configuration).

## Architecture and decisions

- **The artifact is the parser — one object owns both passes and the tree check.** `AvroSchemaParser` — compiled once per (id,
  flavor) at fetch time, stateless per call — is a `PayloadParser<Object>`; the record-scope enforcer consumes it
  today, the payload-scope validation plugin lands next (format-extraction plan, step 7), the codec plan consumes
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
  `AvroSchemaCompilerConfig.preFlightWalk` (absent ⇒ on, unconditionally; `false` is the only off switch), and the
  consuming step translates it to `formatLimits` at configure time. The artifact is wiring-neutral and shared per
  (id, flavor); nothing reaches it except through `ParseOptions`.
- **`formatLimitKeys()` declares what the artifact honours** — `avro.maxDeclaredItems`, `avro.preFlightWalk`;
  keys are matched at configure time against the pipeline's limits.
- **Dependency direction:** format → schema-model; never format → framing; framing never depends on format.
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

Declare a normal-scope dependency on this module (it is co-installed with `manipulation-schema-registry`
deployments that validate Avro). Deployments check `AVRO` payloads through the record-scope enforcer today; the
payload-scope path (and the codec) land with the format-extraction plan's steps 7 and the codec plan. The javadoc —
`AvroSchemaCompiler`, `AvroSchemaParser`, and the package documentation — is the contract.

## See also

- `manipulation-schema-model` — `SchemaCompiler`, `SchemaEntry`, `SchemaCompilers`, the failure types
- `manipulation-framing-confluent` — the wire framing and the registry client
- `manipulation-format-json-jackson2` — the sibling format module (JSON)
- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — the enforcer section
