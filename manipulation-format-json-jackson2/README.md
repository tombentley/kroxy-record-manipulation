# manipulation-format-json-jackson2

JSON (RFC 8259) payload codec and JSON manipulations for the payload-scope SPI: a Jackson 2 `JsonCodec`,
`JsonRemoveProperties` and `JsonApplyPatch` — the reference format module. Also home of the built-in `JSON`
schema compiler and the shared JSON validation helpers.

## What this module does

This module teaches the pipeline JSON. `JsonCodec` parses RFC 8259 documents into Jackson 2 `JsonNode` trees
(tagged `(JsonCodec.class, null)` — JSON is schemaless) and encodes them back. `JsonRemoveProperties` deletes
properties matching Proxy User-configured JSONPaths; `JsonApplyPatch` applies a configured RFC 6902 patch. They are
payload-scope plugins — typically nested under `ApplyTo` in a record-scope step, or under `Chain`.

`JsonSchemaCompiler` (`@Plugin`, registered in `META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler`)
is the built-in compiler for registry-served `JSON` documents (strict parse, dialect from `$schema`, remote
`$ref`s never fetched). `JsonValidation` is the strict decode/validate path the record-scope enforcer applies —
trailing tokens and duplicate keys rejected, UTF-8 only. Both are **transitional**: the JSON flavor's artifact
recasts as a `PayloadParser<JsonNode>` (strict parse shared with the codec, fail-fast per call, bounded problems,
networknt 2.x), at which point this module sheds the standalone helpers. The raw type (`JSON`) and the tree token
(`jackson2`) are stable across that recast.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Proxy Users
configure this module's plugins by implementation name; nothing outside this repository consumes its Java types.
A third-party format plugin may depend on this module for its codec — that is the supported path (public codec
surface, conformance kit from `manipulation-spi`'s test-jar) and must stay easy.

One flavour of a format per deployment: `jackson2` is *the* Jackson 2 JSON flavour; flavours of one encoding must
never coexist on one classpath, and trees are not portable across flavours.

Javadoc is the contract.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-04 | `JsonRemoveProperties` removes properties matching startup-compiled JSONPath; a no-match returns the same payload reference-identical. | `JsonRemoveProperties`; `JsonRemovePropertiesTest` |
| FR-SR-07 (collaborates) | Schema types plug in as `SchemaCompiler` plugins discovered by the proxy runtime's plugin registry; the loaded set fails configuration naming both classes and code sources on a duplicate (raw type, tree type) capability. | `JsonSchemaCompiler`; `manipulation-schema-model`'s `SchemaCompilers`; `ServiceRegistrationTest` |
| FR-SR-06 | JSON Schemas compile per `$schema` (absent → 2020-12; unrecognised → content failure); remote `$ref`s are never fetched — the loader refuses every external resource, at compile time and at validation time. | `JsonSchemaCompiler`; `JsonSchemaCompilerTest#remoteRefIsNotFetchedAtCompileTime`, `JsonValidationTest#jsonSchemaWithRemoteRefNeverFetchesIt` |
| FR-PLG-05 | `JsonApplyPatch` strictly applies a startup-validated RFC 6902 patch; non-JSON input fails JSON steps permanently; a patch applied to nothing changes nothing reference-identically. | `JsonApplyPatch`, `JsonCodec#read`; `JsonApplyPatchTest`, `JsonCodecTest` |
| FR-SPI-02 / FR-SPI-03 | `PayloadCodec`/`CodecTag` implementation: tree sharing across steps with matching tags (`(JsonCodec.class, null)`) or re-encode on mismatch — never a correctness compromise. | `JsonCodec`; `aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks` |
| UC-1 | Mask or remove JSON properties on produce or fetch. | `JsonMaskIT` (`manipulation-it`) |
| UC-7 | Composed JSON steps on one member via `ApplyTo`/`Chain`. | `ChainTest` (`manipulation-plugins`), `ApplyToBridgeFilterTest` (`manipulation-filter`) |
| NFR-DEP-03 | Codecs and SPI-visible modules are never shaded/relocated/repackaged. | `spi.payload.package-info`; this module's javadoc |

Collaborates on: FR-SPI-03 (the reuse rule is exercised here), NFR-DEP-01.

## Threat model

**Trusted:** the Proxy User's configuration (JSONPaths, the patch document, mapper overrides) and the classpath
plugins the Proxy User owns — the enumerated compiler included. **Untrusted:** the JSON payloads flowing through,
and the schema documents the registry serves.

| Threat | Mitigation |
|---|---|
| Hostile payload exploiting parser ambiguities (trailing garbage, dup keys, huge exponents) | Strict parse: `FAIL_ON_TRAILING_TOKENS`, duplicate keys rejected, UTF-8-only with optional leading BOM, floats materialised as `BigDecimal` — no silent reparse, no lossy re-encode |
| Deep-nesting / huge-collection payloads exhausting heap | No structural depth cap in this module — bounded indirectly by the frame size caps (`resourceControl`) and the inflight budget; not bounded *per payload* — accepted, documented |
| JSONPath from config exhibiting catastrophic backtracking / evaluation blowup | JSONPaths are Proxy User-controlled (trusted); Jayway's evaluation cost is unbounded — Proxy User's responsibility; no mitigation for hostile *expressions* because there are none (only the Proxy User writes them) |
| Patch document that is not what it claims (wrong ops, bad pointers, missing members) | Validated once at startup — the six RFC 6902 operations, RFC 6901 pointer syntax, required members per op; violations fail startup naming the operation's index |
| Application-time failure midway through a patch leaving a half-patched tree visible | Patch is applied to a **copy** of the document; a failing `test`/pointer application fails the step with the operation and pointer named — the carried tree is never mutated in place |
| Codec copied into a downstream artifact (shading) | Tag identity is `Class`; a shaded duplicate silently deopts every tree-reuse check (never corruption, always slower) — documented as a hard packaging rule, not checked by the build |
| Out-of-range array index in a JSONPath silently "succeeding" on write | `TolerantJacksonJsonNodeJsonProvider` absorbs out-of-range *writes* (documented Jayway asymmetry: read yields no-match, write would otherwise throw) — an over-reach there would hide a real edit, so it is deliberately narrow: only indices beyond the array (never legitimate operations) |
| `FeatureConfigurations` overrides used to silently disable strictness | Overrides are explicit, by fully-qualified feature enum name, at configuration time; unknown names fail configuration |
| Registry serves a hostile JSON Schema at compile time (compiler CPU/memory blowup) | Compilation happens at fetch time only, once per (id, flavor), on the client's daemon executor; a failing flavor is recorded on the entry (fail closed, other flavors unaffected); `StackOverflowError` maps to a permanent, recorded failure. Bounding compiler *CPU/memory* beyond that has **no mitigation** — accepted (compile is at most once per id+flavor per cache lifetime; classpath ownership is the Proxy User's) |
| Registry-served schema with a remote `$ref` makes the proxy fetch internal URLs (SSRF) | The compile-time loader refuses **every** external resource, and the validation path re-applies at use time — zero outbound requests ever; pinned by the remote-ref tests |

**Not a boundary:** this module trusts its configuration completely — a malicious Proxy User can exfiltrate values
into headers (there is no exfiltration channel here without one); the Proxy User is trusted to configure the
pipeline.

## Architecture and decisions

- **Tree-carried, not bytes-carried, payloads.** Trees flow between JSON steps without re-parsing; bytes are the
  seam only at the edges. Encoding happens at most once, at the first `bytes()` call.
- **Reference identity is "unchanged".** No-match paths return the same payload object; the pipeline decides on
  reference identity.
- **Jackson 2, deliberately.** Aligned with the rest of the stack (proxy, Jackson BOM); a `-jackson3` flavour
  would be a separate module and never a co-installed one.
- **Reference implementation of the flavour convention.** `manipulation-format-<format>-<flavour>`, codec +
  co-located manipulations in one module, each transformation in its own package within the module
  (`removeproperties`, `applypatch`); the codec and the shared mapper machinery (`FeatureConfigurations`) stay
  in the shared root package. Third-party format plugins may depend on this module for the
  codec — that supported path is unaffected by the layout.
- **Transitional compiler and helpers.** `JsonSchemaCompiler` and `JsonValidation` (the `validate` package) are
  the legacy compile-and-check path relocated when the framing module dropped networknt: artifacts are a raw
  compiled `JsonSchema`. The JSON flavor plan recasts the artifact as a `PayloadParser<JsonNode>` (strict parse
  shared with the codec, fail-fast, bounded problems) and deletes the standalone helpers; the raw type `JSON`
  and the token `jackson2` are stable across the recast.
- **Features are configuration, not code.** `FeatureConfigurations` applies Proxy User mapper overrides on top of
  the strict defaults, validated at startup.
- **RFC 6902 patch validated once, applied to a copy.** Startup validation is the gate; run time is strict and
  atomic over a copy.

## Using it

Read the package documentation — it carries the caller contract (tag identity, no-change signal, strict parse,
overrides). Typical wiring: `ApplyTo` → `JsonRemoveProperties` / `JsonApplyPatch`, or inside a `Chain`; see
[docs/proxy-user-reference.adoc#steps](../docs/proxy-user-reference.adoc#steps) and
[docs/plugin-developer-guide.adoc](../docs/plugin-developer-guide.adoc) (zero-marshalling, codec use). To prove a codec:
run `PayloadCodecConformanceTest` from `manipulation-spi`'s test-jar.

## See also

- [docs/plugin-developer-guide.adoc](../docs/plugin-developer-guide.adoc) — codec development and the zero-marshalling rule
- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — Proxy User configuration
- `manipulation-spi` — `PayloadCodec`, `CodecTag`, the conformance kit
- `manipulation-schema-model` — the schema model this module's compiler implements
- `manipulation-framing-confluent` — the wire framing and the registry client
