# 0027. Framing is deframed at the head; the payload carries the schema identity; the carried codec re-frames at the boundary

Status: Superseded in part by 0029 — the fused head is gone (`Deframe` deleted; resolve → read → op →
write); 0029 keeps this ADR's head/carry/boundary decisions (framing stripped once at the head, the identity
rides the payload, the boundary re-frames via the carried codec, header framing first-class). This ADR is
amended, not rewritten
Date: 2026-12-24 (decided 2026-12-24)
Origin: `dev/plans/2026-12-framing-pipeline.md` (owner rulings settled 2026-12-24; D2, D3, D6, D7 as
settled then, module named `manipulation-frame`). Supersedes the per-plugin framing-plumbing pattern;
amends ADR 0016 (header framing landed as anticipated there) and ADR 0023 (validation on deframed members)

## Context

Every framed plugin re-implemented the same plumbing inline: `ConfluentFraming.require` (sync frame read)
→ `client.schemaForIdAsync(id)` (fetch-coalesced, compile at fetch, poison-cached) → parse → check/mask →
on edit, re-encode and re-frame inline. Consequences, all observed or imminent:

- **Composability broke at the framing boundary.** A second framing family (or Confluent's own header
  framing) would have to be taught to every framed plugin — N plugins × M framings.
- **The schema id — the only link from record bytes to registry schema — never left the framing layer.**
  Downstream steps could not know which schema they were looking at without parsing the frame again.
- **Trees were parsed once per step**, defeating the `CodecTag` zero-marshalling machinery built for exactly
  this (ADR 0011).
- **Framing failure and validation failure were entangled** in each plugin's wiring, duplicating
  failure-mapping boilerplate.

## Decision

1. **Deframing happens exactly once, at the head of a payload pipeline, in a built-in step**
   (`Deframe`, in the new unfrozen `manipulation-frame` module). Everything behind the head sees an
   unframed member plus a schema identity. The head's marker failure (framing absent, frame malformed)
   fails the member permanently, exactly as the framed plugins' inline framing-require did — fail closed,
   same `INVALID_RECORD` mapping, same type (`PermanentTransformException`), same log shape (the enclosing
   `ApplyTo` adds the member context).
2. **The schema identity rides the payload itself** — one SPI addition:
   `@Nullable Object Payload#schemaKey()`. A registry-backed payload reports a `Long` content id;
   families may report their own tokens (e.g. a GUID). Registry ids compare by `Objects.equals`.
   Identity semantics stay those of `CodecTag` (class `==`, key `equals`).
3. **The deframed payload is tree-backed and carries a framing descriptor.** `Payload#framing()` returns
   an out-of-band `Framing` descriptor (family token, prefix length, header name, identity width, encoding
   token, `encode(schemaKey)`) for members whose identity travels in a record header, `null` otherwise.
   `Payload#unframedBytes()` hands a parser the bytes it wants (the member minus its prefix, or the member
   itself for header and unframed framing); `Payload#framedBytes()` hands the wire form. The descriptor
   derives from the framing-aware codec that produced the tree (`FramedCodec#framing()`), so it survives
   edits made after deframing — masking, encryption and re-framing steps can all be reasoned about at the
   boundary. Unedited members serve their original buffer verbatim (writer `context.writeFramed` retains
   it) — Avro byte-identical, JSON whitespace-exact.
4. **The boundary re-frames via the carried codec; there is no terminal plugin and no pipeline-boundary
   hook.** `ApplyTo`'s existing `out.bytes()` call encodes through the carried codec, which wraps its
   output back in the framing (same id, same family, verbatim preamble). For `framing: header` the header
   itself is left on the wire untouched by every payload-scope step; the record-scope bridge rewrites the
   id header at the write-back **when and only when the carried id changed** (e.g. after `Reframe`),
   uniformly across all occurrences, and never injects it back if a step removed it (owner ruling, D6 as
   settled 2026-12-24).
5. **Header framing is a first-class family, not a picked encoding.** `Deframe framing: header` reads a
   signed big-endian integer id from a configured header (`idHeader` — required, never inferred;
   `idBytes: 4` default, `8` for Apicurio-native-style ids). The owner rejected picking one wire format
   (D6, 2026-12-24): history is full of header framings (`__value_schema_id` numeric, Apicurio native,
   Confluent's 16-byte GUID headers), and the design works for all of them through the one descriptor
   mechanism. Confluent Platform 8.1.1+'s 16-byte schema GUID headers are deliberately NOT served here —
   they resolve through a different registry API (GUID fetch, version byte) and would be their own family
   if ever committed. `framing: glue` fails loudly naming the framing and the future
   `manipulation-framing-glue` module.
6. **`ApplyTo` downgrades a byte-identical re-encode to `RecordEdit.keep()`** (one bounded memcmp on the
   `out != in` path only; header framing's id-header rewrite is exempted only when the rewrite is
   actually needed). Restores "unedited framed record ⇒ the record is not reassembled" despite the
   non-identity deframe. Accepted by the owner (D7).
7. **Conformance on deframed payloads stops re-reading frames.** `SchemaRegistryValidate` requires a
   deframed member (`service` configured, no `schemaKey()` ⇒ permanent, naming the missing step). JSON
   conformance validates the carried tree without re-parsing it (NetworkNT against the artifact, the tree
   as edited). Avro conformance validates the carried tree against the compiled schema — the
   tree-typed check (`AvroSchemaParser#validate(Object, ParseOptions)`: record fields by position, unions
   resolved exactly as the writer resolves them, enum symbols within the schema's symbols, fixed bytes of
   exactly the schema's size, `int` values within int32 — the structural counterpart of the materialising
   read). A payload matching no shell the descriptor can name (a foreign tag or an unsupported framing)
   falls back to re-decoding the member's unframed bytes through the artifact with the bounded pre-flight
   walk — decode happens twice for those members only. Problem codes on the tree path are `type`/`enum`/`union`
   (locators stay `/`); `avro.maxDeclaredItems` / `avro.preFlightWalk` bind the byte path only — the head
   decodes every member once with them, and the fallback under this step re-decodes bounded.
8. **`Reframe` is the explicit format/schema-change step** (`manipulation-frame`). Config: `service`
   (registry the target id lives in), `targetId?` (absent = keep the carried id), `encoding?` (Avro:
   `binary` | `json`; JSON Schema: `strict`, the default), `treeType?` (pin the target flavor). No
   cross-format conversion ever — changing the schema's *content* with the same encoding is what
   `targetId` is for. A no-op re-frame (same id, same encoding) transits reference-identical. Magic-byte
   re-frames re-emit the framing; header re-frames rewrite the id header at the boundary (or leave it
   absent if a step removed it).
9. **Failure semantics are preserved end to end.** Framing absent/malformed ⇒ permanent at `Deframe`
   (the same `PermanentTransformException` the inline require threw); unknown id ⇒ permanent
   (negative-cached; poisoned flavors fail forever); registry 5xx/unreachable ⇒ temporary; non-conformant
   ⇒ `SchemaConformanceException` at `SchemaRegistryValidate`; business-rule violation ⇒
   `ValidationException` at the domain step; a framed step without a `Deframe` ahead of it ⇒ permanent at
   record time naming the missing step. Log/`recordErrors` rules unchanged: static messages, code +
   locator only, never payload bytes.
10. **Zero SPI changes beyond the additive surface.** New modules and plugins are unfrozen; existing
    plugins change internals only. `spi.payload` gains `Framing`, `FramedCodec`, `Payload.schemaKey()`,
    `Payload.framing()`, `Payload.framedBytes()`, `Payload.unframedBytes()` and `PayloadContext.writeFramed`
    — additive only, recorded in `docs/spi-compatibility.adoc` `[#pre-freeze-changes]`.

## Consequences

- One decode per member across a framed pipeline. Avro decode happens once, at the head (bounded);
  `SchemaRegistryValidate` checks the carried tree; a member matching no shell falls back to one bounded
  re-decode. The `CodecTag` machinery pays off.
- `ConfluentFraming` disappears from every plugin except the head, the codecs and the tests.
- Every framed config gains `Deframe` in the same change (no release to stay compatible with); ITs, ITs'
  harness, demos and docs move with it.
- The framing header is rewritten at the boundary only when the id went stale (or dropped, never
  re-injected); `Reframe` composes with header framing correctly by construction.
- ADR 0016 is amended: header framing landed as a parameterised `HeaderFraming` in the family module,
  exactly as anticipated there; the family gained the `Framing` out-of-band descriptor contract instead of a
  GUID-specific mode. ADR 0023 is amended: validation on deframed members (the parse path is the head now).
- `manipulation-frame` owns `Deframe` and `Reframe` (unfrozen, READMEs from first commit).

## Rejected alternatives

- **Fold deframing into `SchemaRegistryValidate`** — deletes a step from validation pipelines but strands
  masking-only ones; one deframe implementation, no plugin-pair special cases (owner ruling D2).
- **Bytes-backed deframe + `schemaKey` on `Present`** — byte fidelity always, but no tree reuse across
  steps and two payload kinds carry identity; the tree-backed + retained-original-bytes hybrid was chosen
  (owner ruling D3, as amended: the payload captures the original buffer and a prefix length, and
  `framedBytes()`/`unframedBytes()` carry the two views).
- **A picked header encoding** (varint, int32, GUID) — history shows all coexist; the descriptor
  mechanism serves all of them (owner ruling D6, 2026-12-24).
- **Strip/re-insert the framing header at the head** — payload-scope steps cannot edit headers;
  strip-and-reinsert would need record-scope surgery per family; violates "the proxy is a filter, not a
  framing migration tool". Capture-and-rewrite at the boundary was chosen.
- **`RecordEdit.keep()` for byte-identical re-encodes without the memcmp** — would reassemble every record
  (record re-encode + header conversion) on validation-only pipelines; the bounded memcmp was ruled in
  (owner ruling D7). The memcmp is nearly free next to `bytes()` for an unedited member.
- **Bytes-backed deframe for byte fidelity on JSON without the descriptor** — the descriptor is what makes
  the header family composable at the boundary; without it the header is guaranteed stale after any
  re-framing.

## Notes (corrections recorded, not silently copied)

- Plan D1/D9 sketched `SchemaConformanceException` for framing absence at `Deframe` — as built it keeps the
  `PermanentTransformException` that `ConfluentFraming.require` threw inline (same semantics, same
  `INVALID_RECORD` mapping; the message still names the framing expectation).
- Plan D6's sketch of header framing said "varint/int32" — as built the id is a fixed-width signed
  big-endian integer (`int32` default, `int64` for `idBytes: 8`); a varint length-prefix on every header
  broke the fixed-width Apicurio-native envelope for no gain.
- Plan D8's "Avro conformance validates `payload.bytes()`" — as built, members one of ours are checked by
  the tree-typed conformance check; members matching no shell re-decode from `Payload#unframedBytes()` (the
  member's bytes minus the framing prefix), byte-identical to the member's payload bytes; JSON conformance
  validates the carried tree directly and never re-parses.
- Plan's acceptance criterion "all demos re-walked clean against Apicurio" — demos were updated in the same
  change but not executed (no container runtime available in this environment; ITs exercise the same paths
  in-VM). Demos' README claims are worded to match what was verified here.
- Plan's "header framing is not supported" docs are replaced by the supported behaviour above; the #17
  tracking issue is closed by this work.
- The protobuf framing token stays `framing: confluent` — the message-index preamble is part of the
  Confluent family (owner ruling in this ADR's review, 2026-12-24); a separate `confluent-protobuf` token was
  rejected — the flavor comes from the raw schema type (`PROTOBUF`), as it does for AVRO and JSON.
- Binding-time cross-checks (a startup error for a framed config without `Deframe`) remain a follow-up;
  the record-time failure names the missing step instead.
