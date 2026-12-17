# 0011. Class-typed `CodecTag`; zero-marshalling is an optimisation; payload trees have one owner

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10 – 2026-12-16)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §3.3, P5; `dev/plans/2026-12-spi-redesign.md`
T1, S3, risks (deleted; see git history); `fff13fc`, `60606a3`

## Context

Consecutive payload steps that read the same format should not each re-parse the bytes. Tree reuse
needs a codec identity. The original `CodecTag(String codecId, …)` relied on a naming convention for
uniqueness and had begun smuggling framing into the string (`"confluent-avro"`).

## Decision

- `CodecTag(Class<? extends PayloadCodec<?>> codec, @Nullable Object schemaKey)`. Identity is the
  codec class, compared with `==`, which gives third parties namespacing from the compiler.
  `treeType()` stays a separate, mandatory check (Avro and Protobuf trees share no supertype;
  Jackson 2 and Jackson 3 trees differ).
- Schema-scoped codec instances are the intended pattern for registry codecs, with tag
  `(ShellClass, schemaId)` (ADR 0016).
- **Shading rule.** Codecs and SPI-visible modules must not be shaded or relocated. A shaded
  duplicate silently loses reuse on every tag check; it never corrupts data.
- **Zero-marshalling is an optimisation, never a correctness property.** When tags are compatible
  the tree is reused; otherwise there is one honest re-encode and parse. `write` is lazy, and an
  output identical to the input becomes `keep()`, preserving the byte-splice path. Cross-format
  translation fails loudly or belongs in a mapping plugin.
- **One owner at a time.** Reading a tree takes ownership of it. A modified tree is returned only via
  `context.write(codec, tree)`, after which the input payload is spent. Branching or try-or-keep
  logic snapshots first (`Payload.ofBytes(member.bytes())`) or edits a copy.

## Consequences

- Reuse across steps happens only inside one payload lifecycle (a `Chain`, ADR 0013) and only
  between tag-compatible codecs.
- Registry ids are unique per registry, so id-keyed tags can collide when two registries serve one
  JVM. This is an accepted, documented constraint, with a fingerprint-keyed escape hatch if needed.
- Still open: the codec-uniformity lint and `payload.transcodes` metric (#10); a cross-step memo
  beyond `Chain` (#14).
