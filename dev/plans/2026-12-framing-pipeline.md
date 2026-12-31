# Plan — Framing is the head's job: deframe once, the payload carries the schema identity, the carried codec re-frames at the end

**Status:** implemented 2026-12-24 (ADR 0027). Owner rulings settled in review 2026-12-24 unless noted:
D2 — separate `manipulation-frame` module (framing pipeline), as recommended. D3 — **as amended by the owner**:
the payload captures the original byte buffer; `framedBytes()`/`unframedBytes()` carry the two views (no
`present`-descriptor needed for the framing prefix — the carried codec reports `prefixLength()`); region is
`TreeBacking` with a retained original buffer. D6 — **as amended by the owner**: no picked header encoding;
`Framing` out-of-band descriptor (family, prefixLength, header, idBytes, encoding, encode) derived from the
carried codec; the header-framing semantics are *capture which header to (re)inject or replace at the boundary*;
an in-pipeline removal is respected and no id is injected back; multiple occurrences are rewritten uniformly;
a null-valued occurrence is rewritten too. The Confluent 2026 GUID-headers format is a future family (its own
registry API), not served. D7 — byte-compare downgrade accepted (in this change). Module name: `manipulation-frame`.
Reframe: in this change. Protobuf framing token: stays `confluent` (the message-index preamble is part of the
family). This plan's implementation is complete modulo the notes in ADR 0027 (binding-time cross-checks are a
follow-up).

Supersedes the "each framed plugin does its own `ConfluentFraming.require`" pattern; amends the unlanded
masking / field-encryption / protobuf-domain-validation plans — see *Amendments to unlanded plans* (those plans
were pre-amended to the head design on 2026-12-24 naming this plan and ADR 0027).

**Goal.** One framing-aware step at the head of a payload pipeline; every step behind it is framing-free.
The head (`Deframe`) strips the framing and passes down a payload that carries the schema identity (the id).
Plugins may transform the datum and may attach a different schema identity to their output (a new id, a new
encoding). The member that reaches `ApplyTo`'s write-back serializes itself via the codec its payload carries —
usually the same format, schema and id it arrived with, but the format and the id may change deliberately
(Avro binary → Avro JSON; same id or a new one). `ConfluentFraming` disappears from every plugin except the
head and the codec layer.

This plan exists because it must land **before any more plugins are written** — masking, field encryption and
protobuf domain validation are all still proposals, and they must be born on the deframed model, not weaned off
the framed one later.

**Non-goals.**

- No AWS Glue, no Apicurio legacy v2 (8-byte) framing — the design reserves the seam for them (below), nothing more.
- No cross-format tree conversion in `Reframe` (Avro GenericRecord ⇄ Jackson JsonNode) — demand-gated
  follow-up. `Reframe` v1 is same-format re-encoding (Avro binary ↔ Avro JSON; JSON Schema stays JSON).
- No change to record-scope framing concepts (`InjectHeader`, gates) beyond what `ApplyTo` already does.
- No header (`__value_id`) *removal or injection* — header framing leaves the header on the wire; see *Header
  framing* below for why that is correct rather than a gap.
- No performance work beyond what the design yields for free (one shared parse) and the one optional task called
  out (entry points); no benchmark gate (#40 stays non-gating).
- No compatibility shim: 0.1.x configurations name the new head explicitly. Configs, ITs, demos and docs move in
  the same change. This project has no release to be compatible with yet.

## The problem (today)

Every framed plugin re-implements the same plumbing inline: `ConfluentFraming.require` (sync frame read + copy) →
`client.schemaForIdAsync(id)` (fetch-coalesced, compile at fetch, poison-cached) → parse → check/mask → on edit,
re-encode and re-frame inline. Concretely: `SchemaRegistryValidate`, `AvroDomainValidation`, `JsonDomainValidation`
(framed mode). Consequences, all observed or imminent:

- **Composability breaks at the framing boundary.** A second framing family (Glue — ADR 0016 already anticipates
  a `manipulation-framing-glue` module; or Confluent **header** framing, tracked as #17) would have to be taught
  to every framed plugin. That is N plugins × M framings.
- **The schema id — the only link from record bytes to registry schema — never leaves the framing layer.**
  Downstream steps cannot know which schema they are looking at without parsing the frame again.
- **Trees are parsed once per step.** `SchemaRegistryValidate` parses with the conformance artifact;
  `AvroDomainValidation` re-requires the frame and re-parses with the strict codec; masking (when it lands) would
  parse a third time. The `CodecTag((ShellClass, id))` zero-marshalling machinery (ADR 0011) exists precisely to
  avoid this and is currently unused on the framed path.
- **Framing failure and validation failure are entangled** in each plugin's wiring, duplicating failure-mapping
  boilerplate.

## Settled decisions

**D1. Deframing happens exactly once, at the head of the payload pipeline, in a built-in step.** Everything behind
the head sees an unframed member plus a schema identity. The head's marker failure (framing absent, frame
malformed) fails the member permanently, exactly as `SchemaRegistryValidate`'s does today — fail closed, same
`INVALID_RECORD` semantics, same exception type (`SchemaConformanceException`), same log shape.

**D2. The head is a new built-in plugin, `Deframe`; the terminal re-framer is the carried codec, and the
"change my output" capability is `Reframe`.** Both live in a new unfrozen module `manipulation-frame` (depends on
`manipulation-framing-confluent`, `manipulation-format-*`, `manipulation-schema-model`; not SPI-covered; READMEs
per AGENTS.md from first commit). `SchemaRegistryValidate` is **not** merged with `Deframe` — validation-only and
masking-only pipelines (`Deframe → AvroRedaction`) both work, one deframe implementation, no plugin pair special cases.
**(owner ruling)** — the alternative (fold deframing into `SchemaRegistryValidate`) deletes a step from validation
pipelines but strands masking-only ones.

**D3. The schema identity rides the payload itself: a tree-backed `Present` tagged `(ShellCodec, schemaKey)`.**
`schemaKey` is the registry content id (a `Long`) for registry-backed codecs, or the SDK fingerprint for
schemaless ones (ADR 0011). No frame is needed after the head: the payload *is* the raw member, decoded, with its
identity in the tag. Consequences:

- Every downstream step that decodes uses `context.read(codec)` with a codec built for that `(shell, id)` —
  tag reuse gives **one parse per member across the whole chain**, and the registry artifact is fetched once
  (coalesced; per-step fetches hit the poison-cached entry).
- Re-framing at the end costs **nothing extra**: `ApplyTo`'s existing `out.bytes()` call encodes via the carried
  codec, which wraps its output back in the framing (same id, same family, verbatim preamble).
- One SPI addition is required: **`@Nullable Object Payload.schemaKey()`** — the carried identity, or null
  (`Null`, `Empty`, bytes-backed payloads, unframed payloads). Additive-only; `Payload` is sealed and
  SPI-covered; recorded in `docs/spi-compatibility.adoc` `[#pre-freeze-changes]`. Identity semantics stay those of
  `CodecTag` (class `==`, key `equals`). No other SPI change. `PayloadContext` is unchanged — the record context
  (topic/partition/headers) was already there and is what header framing reads.
- A tree-backed payload loses the original bytes (a `Present` is bytes XOR tree). Re-encoding at the boundary is
  **Avro byte-identical** (encoding is deterministic given datum + schema) and **JSON-equal-but-not-byte-equal**
  (re-serialization drops insignificant whitespace; key order is preserved by Jackson). Accepted **(owner ruling)**;
  see D7 for the mitigation that keeps "untouched record ⇒ zero reassembly" affordable.
- The deframed payload is **not** reference-identical to the member (the frame is gone). `out != in` at
  `ApplyTo` is therefore expected for every framed record — that is why D7 exists.

**D4. The end-of-pipeline serializer is the payload's carried codec; `ApplyTo`'s existing `bytes()` call is the
serialization boundary — there is no terminal plugin and no pipeline-boundary hook to build.** A record whose
pipeline edits nothing encodes exactly once (memoized on first `bytes()`), through the same codec that tagged it:
same format, same schema, same id, framing re-applied verbatim (Confluent: magic byte + same id + payload; header
framing: the value was never framed — nothing to re-add, header untouched as on the wire).

**D5. `Reframe` is the explicit format/schema-change capability** — the one thing no implicit mechanism can do.
Built-in payload-scope plugin in `manipulation-frame`; config: `service` (registry the target id lives in —
usually the same one), `targetId` (optional; absent = keep the carried id), `encoding` (optional; the format's
encoding variants — Avro: `binary` | `json`; JSON Schema: absent/only `strict`), `treeType` (optional pin). The
tree is tag-reused where compatible; the output payload is tagged `(TargetShell, targetId-or-carried-id)`, so the
boundary `bytes()` emits the target form. Incoherent configurations fail at startup (unknown `encoding` for the
format; `targetId` whose fetch fails the way registry failures do). **No cross-format conversion** (see
non-goals); changing schema *content* with the same encoding is a schema change, i.e. `targetId`.

**D6. Two framing families in v1: `confluent` (magic byte) and `header` (record-header id) — see *Header framing*
for the full semantics. Glue is out of scope; the seam is `Deframe`'s `framing:` token plus one shell class per
(framing × encoding) — ADR 0016's recipe, finally executed.** `manipulation-framing-confluent` survives as the
Confluent family module (wire primitives only; gains the header-framing sibling class); a future Glue family is
its own module, so Confluent classpaths never see AWS types.

**D7. `ApplyTo` downgrade: if `out != in` but `out.bytes()` content-equals the member's bytes, emit
`RecordEdit.keep()`.** One bounded `memcmp` on the `out != in` path only; restores the "unedited record ⇒ the
record is not reassembled" property for the common framed validation pipeline despite D3's non-identity deframe.
Recommended, small, same-change **(owner ruling: worth it?)**.

**D8. Conformance on deframed payloads stops re-reading bytes.** `SchemaRegistryValidate` requires a deframed
member (`service` configured, no `schemaKey()` ⇒ **permanent**: "deframing step not configured" — fail closed,
naming the missing step). JSON conformance validates the tree directly (networknt `JsonSchema.validate(JsonNode)`).
Avro conformance validates `payload.bytes()` — the memoized re-encode, which for Avro is byte-identical to the
member, so the artifact parse (`ByteBuffer`-based `PayloadParser` SPI) is reused unchanged. On success both return
the payload reference-identically (`out == in`), so the rest of the chain round-trips to `keep()` and only the
head's deframe is an edit — amortised by D7.

**D9. Failure semantics are preserved end to end.** Framing absent/malformed ⇒ `SchemaConformanceException`
(permanent) at `Deframe`. Unknown id ⇒ permanent (negative-cached per id, poisoned artifacts fail forever).
Registry 5xx/unreachable ⇒ temporary (retriable). Non-conformant ⇒ `SchemaConformanceException` (permanent) at
`SchemaRegistryValidate`. Business-rule violation ⇒ `ValidationException` at the domain step. Config without a
`Deframe` ahead of a framed step ⇒ permanent at record time with a message naming the missing step; binding-time
cross-checks (Deframe present in a Chain that targets `recordValue` with a registry service elsewhere) are a
follow-up if the startup ergonomics demand it. Log/`recordErrors` rules unchanged: static messages, code +
locator only, never payload bytes.

**D10. The registry fetch happens in `Deframe` (once, coalesced) and again per consumer step (cache hit).** The
per-step fetch is a cache lookup, not a network call; the coalesce/poison machinery is unchanged
(`manipulation-schema-model` / `manipulation-framing-confluent`, ADR 0017).

**D11. Zero SPI changes beyond D3.** New modules and new plugins are unfrozen; existing plugins change internals
only. The `PayloadCodec`/`CodecTag` contracts (ADR 0011) are used as designed — this is the landing they were
built for.

## Header framing (the part to get right)

Confluent's header framing carries the schema id in a record **header** (`__key_id` / `__value_id`); the value
is raw bytes. Implications:

- **The wire shape is already the final wire shape.** There is nothing to strip from the payload and nothing to
  re-add at the boundary. `Deframe` does **not** remove or rewrite the header, and `ApplyTo` must not either —
  consumers elected to header framing for their own reasons; the proxy is a filter, not a framing migration tool.
- **The value's payload carries no frame.** `Deframe` with `framing: header` reads the id from
  `PayloadContext.headers()` (the resolved view every payload-scope step already receives), parses the payload
  bytes with the registry-compiled artifact, and returns the same raw bytes as a tree-backed payload tagged
  `(ShellCodec, id)`. The bytes that appear on the wire are exactly the bytes that appeared on the pipe in —
  byte fidelity is *better* than for magic-byte framing.
- **Key vs value is per-`ApplyTo`, configured explicitly.** A `recordKey` `Deframe` takes `idHeader: __key_id`;
  a `recordValue` one takes `idHeader: __value_id`. `Deframe` is payload-scope and must not guess which member it
  serves — no inference, no defaults beyond the two Confluent names being wrong in exactly one member each anyway.
  (`framing: confluent` needs no `idHeader` and rejects it at binding time.)
- **Malformed header** (missing, wrong length, undecodable varint/int32) ⇒ permanent at `Deframe`, naming the
  header and the member — never header bytes.
- **Empty framing on a header-framed record is the same as everywhere**: `Payload.Empty` ⇒ zero bytes is not
  conformant ⇒ permanent.
- **Glue remains a module, not a mode.** `framing: glue` in v1 ⇒ `PluginConfigurationException` naming the framing
  and pointing at the (future) `manipulation-framing-glue`. Deliberately loud, not silently mapped to Confluent.

`manipulation-framing-confluent` gains the header-framing sibling (`HeaderFraming` — same `Frame` shape minus
payload reframe: `require` reads the header from the context, and re-emit is the identity function). The magic-byte
machinery is unchanged.

## The framed shell codecs (ADR 0016's recipe, executed)

Format modules compose one final shell class per (framing × encoding), no logic of their own (encode = encode
of the inner codec + frame wrap; decode = frame-strip is not needed — `Deframe` did it — the shell decodes raw
payload bytes):

| Module | New class(es) | Tree type | Tag |
|---|---|---|---|
| `manipulation-format-avro-generic` | `ConfluentAvroGenericCodec`, `HeaderAvroGenericCodec` (+ `…AvroJson…` siblings if Avro JSON lands with `Reframe`) | `GenericRecord` | `(ShellClass, id)` |
| `manipulation-format-json-jackson2` | `ConfluentJsonCodec`, `HeaderJsonCodec` | `JsonNode` | `(ShellClass, id)` |
| `manipulation-protobuf-masking` work, later | `ConfluentProtobufCodec`, `HeaderProtobufCodec` | `DynamicMessage` | `(ShellClass, id)` |

Codec instances are schema-scoped, cached per `(shell, id)` in a bounded LRU inside `Deframe` (creation is a
wrapper around an already-cached artifact — the cache exists to keep `CodecTag` allocation hot paths flat).
ADR 0011's shading rule restated for the shells: never shaded, never relocated.

## Configuration surface (sketch)

```yaml
steps:
  - plugin: ApplyTo
    config:
      recordMember: recordValue
      via:
        plugin: Chain
        config:
          steps:
            - plugin: Deframe              # 1. framing is stripped here, once
              config:
                service: registry           # the SchemaRegistryClientFactory named service
                framing: confluent          # or: header (+ idHeader), see above
            - plugin: SchemaRegistryValidate   # 2. conformance (reference-identical on success)
              config:
                service: registry
            - plugin: AvroDomainValidation    # 3. business rules — no frame, no ConfluentFraming
              config:
                service: registry
                validations: [ … ]
```

`AvroDomainValidation`/`JsonDomainValidation`: `service` now means "registry service to resolve the carried schema
against" — the frame discriminator disappears; **service configured + no `schemaKey()` on the member ⇒ permanent
("deframing step not configured")**, replacing today's frame requirement. Absent `service` keeps unframed mode
unchanged. `treeType` semantics unchanged.

`SchemaRegistryValidate`: `service` (required) as today; reference-identical on success; no framing code.

`Reframe`: `service`, `targetId`?, `encoding`?, `treeType`? as per D5.

## Tasks

1. **SPI addition** — `Payload.schemaKey()` + Javadoc (the one contract change; additive); `spi-compatibility.adoc`
   pre-freeze-changes entry; javadoc for `TreeBacking` behaviour. Unit tests: accessor per payload case;
   tag identity round-trip (`context.write(codec, tree)` → `as(codec)` reuse).
2. **`manipulation-framing-confluent`** — `HeaderFraming` (`require` from `PayloadContext.headers()`; re-emit is
   identity; value bytes untouched); tests incl. malformed/missing header, wrong length, multiple occurrences
   (first-wins, documented), key vs value.
3. **Format-module shells** — the table above (JSON + Avro); encode = inner codec + frame wrap
   (`ConfluentFraming.frame(id, tree.bytes)` / header: inner bytes only); tests incl. byte-identical Avro
   round-trip, `(Shell, id)` tag equality and reuse via `as()`.
4. **`manipulation-frame`** — new unfrozen module + README: `Deframe` (D2, D6, D9) and `Reframe` (D5);
   bounded codec LRU; failure mapping per D9; startup binding rejects `framing:` unknown tokens, `idHeader` with
   `framing: confluent`, empty configs. Unit tests for every failure mode and both families; a parser-allocation
   test (framed pipeline parses exactly once per member).
5. **`manipulation-schema-registry`** — deframe-free `SchemaRegistryValidate` (D8); permanent when `service` set
   and member carries no `schemaKey()`; JSON tree conformance; Avro via memoized re-encode; unit tests re-baselined
   (fixture: deframed payloads built via the new shell codecs — `manipulation-it` MockRegistry path).
6. **`manipulation-json-validate` / `manipulation-avro-validate`** — drop `manipulation-framing-confluent`
   dependency and all framing code paths; resolve `schemaKey()` (service + no key ⇒ permanent); unit tests
   re-baselined; the pinned-type warning (JSON) unchanged in behaviour.
7. **`manipulation-filter` (`ApplyTo`)** — D7 byte-compare downgrade; focused unit test (out != in, equal bytes ⇒
   `keep()`; unequal ⇒ edit). **(owner ruling)**
8. **ITs** — `SchemaRegistryValidateIT` re-baselined to `Deframe → SchemaRegistryValidate`; new `DeframeIT`
   (magic-byte and header framing; deframed validation-only pipeline yields `LF-clean keep()`; malformed frame ⇒
   `INVALID_RECORD`; header-framed key and value in one record); `AvroDomainValidationIT` re-baselined.
9. **Demos + docs sweep** — every framed config gains `Deframe` (`schema-registry-validate`,
   `json-domain-validation` framed variant, `avro-domain-validation`, `avro-domain-validation-exhaustiveness`,
   `proxy-misconfiguration` configs); demo READMEs re-walked (`down.sh` → `up.sh` → produce);
   `proxy-user-reference.adoc` (`Deframe`, `Reframe`, refactored plugin entries, header framing, ordering rule
   updated); `_modules/con-fail-closed.adoc` (header framing now supported via `framing: header` — the
   "not supported" note is removed); `_modules/con-two-scopes.adoc` if it names framing anywhere; developer-guide
   note; module READMEs for every touched module; `docs/spi-compatibility.adoc`; root README module table.
10. **ADR 0027** — "framing is deframed at the head; the payload carries the schema identity; the carried codec
    serializes at the boundary"; supersedes the framing-require parts of the per-plugin plumbing pattern; amends
    0016 (Status line) and 0023 (validation parse path).
11. **Amend unlanded plans** (same change): see *Amendments to unlanded plans* below.

Dependency order: 1 → 2/3 (parallel) → 4 → 5/6 (parallel) → 7 → 8 → 9/10/11.

## Amendments to unlanded plans (recorded as they are amended)

- `dev/plans/2026-12-avro-masking.md` — "Plugin behaviour (`AvroRedaction`)" plumbing becomes:
  `Deframe` (head) → parse is the tag-reused artifact read; no-match ⇒ reference-identical (unchanged);
  match ⇒ `context.write(carriedCodec, tree)` — **re-frame with the same id and preamble is the carried
  codec's job**, not the plugin's. Dependency bullet drops `manipulation-framing-confluent` (shell codecs come
  from `manipulation-format-avro-generic`); "Duplication accepted" note about the encode path is withdrawn
  (codec absorbs it here).
- `dev/plans/2026-12-protobuf-masking.md` — `ProtobufFraming` (task 3) folds into `Deframe`
  (`framing: confluent` + a `protobuf` flavor of the head, or `framing: confluent-protobuf` — token decided in
  this plan's implementation, owner ruling) and the new shell `ConfluentProtobufCodec`; `ProtobufFraming.require`
  disappears from `ProtobufMask`; index-preamble handling lives in the shell's write. "Zero SPI changes" survives
  (the `schemaKey()` addition is this plan's). Module READMEs and the masking dependency notes updated likewise.
- `dev/plans/2026-12-domain-validation-protobuf.md` — parse path becomes
  `Deframe → artifact → DynamicMessage` (identical steps, no `ProtobufFraming.require`); "identical to
  `ProtobufMask`/`SchemaRegistryValidate`" now reads true again.
- `dev/plans/2026-12-domain-validation-json.md` — framed mode becomes: `Deframe` strips; `schemaKey()` resolves
  the schema; the best-effort pinned-type warning is unchanged (it never consumed the frame). The
  "presence of `service` *is* the declaration of framing" line is replaced by "presence of `service` +
  deframed member is the declaration of framing; a raw framed member fails closed naming the missing `Deframe`".
- `dev/plans/2026-12-domain-validation.md` — umbrella: the "Parse path" bullet (framing require → fetch) points at
  this plan; the ordering story is unchanged (conformance → domain) but the mechanism is the head.
- `dev/plans/2026-12-field-encryption.md` — "framing-schema-id varint" inside the AEAD now records
  `Payload.schemaKey()` (same value, different provenance); "re-encode and re-frame" becomes "`context.write`
  with the carried codec"; the mandatory schema-id pinning rule is unchanged in substance and cheaper to enforce
  (no frame parse in `FieldDecrypt`).
- `dev/plans/2026-12-post-merge-mop-up.md` — the "header framing unsupported" note moves: supported via
  `Deframe`/`framing: header`; the tracking-issue reference (#17) is closed by this work; the `manipulation-frame`
  module is added to the module-list checklist.

Each of those plans gains a dated amendment preamble (like the 2026-12-21 owner-ruling preambles) naming this
plan and ADR 0027, plus the pointed edits above — nothing else is rewritten.

## Acceptance

- A framed pipeline parses each member exactly once (unit test with a counting `PayloadCodec`).
- Unedited framed record ⇒ `RecordEdit.keep()` (D7 test) or, at worst, an identical-bytes edit — and identical
  bytes on the wire, always (Avro ITs byte-compare against the produced record; JSON ITs compare ASTs).
- Validation-only framed pipeline after refactor emits **zero** `RecordEdit`s other than the head's deframe
  (identity assertions in `DeframeIT`) — and after D7, zero edits overall for Avro.
- Header-framed record: value bytes on the wire are byte-identical to the produce-side bytes; the id header is
  present exactly once, unchanged.
- Every unlanded plan listed above names this plan in its amendment preamble.
- All demos re-walked clean (`down.sh` → `up.sh` → produce/consume) against Apicurio; the `proxy-misconfiguration`
  startup failure for a framed config without `Deframe` is demonstrated and documented.
- No module outside `manipulation-frame`, `manipulation-framing-confluent`, the two format modules, the two
  validate plugins, `manipulation-schema-registry`, `manipulation-filter`, `manipulation-spi`, `manipulation-it`,
  demos and docs is touched.

## Owner rulings (settled 2026-12-24)

1. **D2** — separate `Deframe`/`Reframe` module: settled as recommended (`manipulation-frame`).
2. **D3** — settled as amended by the owner: the payload captures the original byte buffer and a prefix length;
   `framedBytes()`/`unframedBytes()` carry the two views. (The `Non-sealed Present` variant was also on the
   table; not taken.)
3. **D7** — settled as recommended: in this change.
4. **D6** — settled as amended by the owner: no picked header encoding; the `Framing` out-of-band descriptor
   (family/header/idBytes/encode) derived from the carried codec; idHeader is required, never inferred; the
   protobuf framing token stays `confluent` (the message-index preamble is part of the family).
5. **`Reframe`** — settled as recommended: in this change.
6. **Module name** — settled as recommended: `manipulation-frame`.

## Risks

- **Byte-compatibility of unedited framed records.** D3 loses original bytes for JSON. Mitigated by D7 for the
  edit path; semantic identity is preserved either way. If this is unacceptable, ruling 2 flips to bytes-backed.
- **`payload.bytes()` inside the pipeline** (e.g. conformance on Avro, D8) forces the memoized encode even for
  validation-only pipelines. For Avro it is byte-identical and unavoidable without tree-typed conformance; flagged
  as a follow-up (`AvroTreeValidate`) if the cost shows up.
- **Codec class identity vs shading** (ADR 0011) — the shells must never be shaded; the failure mode is silent
  deopt to re-encode+parse, never corruption. Restated in the shells' `package-info.java`.
- **Deframe as a new mandatory step** — every framed config breaks at record time with a (loud, named) missing-step
  error until updated. Accepted: no release exists to stay compatible with; ITs and demos move in the same change.
- **Interaction with `Chain`'s reference-identical rule** — the deframed payload flows through `Chain` unchanged
  on success (identity preserved across links), so the chain's keep() contract is unaffected; only `ApplyTo`'s
  boundary comparison sees `out != in` (D7 handles it).
