# Plan — Field-level encryption for masked records (`FieldEncrypt` / `FieldDecrypt`)

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the head this plan composes behind is `SchemaResolution → ReadAvro`/`ReadJson`; `Reframe` references are slimmed (`targetId`/`encoding`/`targetService` only).


**Status:** proposed 2026-12-21. Depends on `2026-12-payload-header-editing.md` (the `appendHeader` /
`removeLastHeader` SPI); requires the Avro/Protobuf masking plans to land first (the mask passes, path
library, registry machinery). The path selection core is specified in ADRs 0024/0025 (factored out
2026-12-21); references to `manipulation-path-core` below point there. Amended 2026-12-21 (owner ruling):
zero-candidate artifact poisoning adopted family-wide — this is where it matters most, see Decision 17.
Amended 2026-12-24: framing moves to the head — `Deframe` strips framing once and the payload carries the
schema identity (`dev/plans/2026-12-framing-pipeline.md`, ADR 0027). The framing-schema-id recorded inside the
AEAD below is the carried `Payload.schemaKey()`; re-framing is the carried codec's job; `FieldEncrypt`/`FieldDecrypt`
never parse framing.

**Goal.** A Proxy User performs **schema-preserving field-level encryption** of selected Confluent-framed
Avro/Protobuf record fields: every value a configured selector selects is (a) replaced in the tree with the
configured mask literal, exactly as in the masking plans, and (b) encrypted — as the *pristine* value — into a
single AEAD envelope carried in one record header. The masked record remains schema-valid and safe for
unprivileged applications to consume; a privileged pipeline stage can later unmask by unwrapping a DEK under
a KEK, opening the envelope, and applying each value back at its locator. One fused pass, one decode, never a
partial outcome.

**Non-goals.**

- No encryption without masking. `encrypt: true` requires the same `with` literal as a plain mask; the masked
  record is the artifact unprivileged parties see, always.
- No key- or header-member encryption in v1 (the envelope's member byte reserves `key`; `recordValue` only).
- No unpacking of protobuf `Any`/`Struct`; like the protobuf plan, they are opaque positions (whole-`Any`
  replacement only).
- No client-side decryption library for applications; unmask is a proxy-side step. The header format is stable
  from v1 precisely so that can change later without a wire break.
- No randomized mask literals (that is the determinism follow-up). Mask constants still betray positions to a
  schema-aware reader who knows the configured constants — accepted, documented in the threat model.
- No per-field KEK selection (one envelope, one KEK, one DEK per record per KEK). Selective unmask of one
  entry without the DEK is out of scope; the KMS unwrap yields the whole DEK by design.
- No record-scope variant, no SPI additions beyond the header API plan.
- No stripping of the masked record's other bytes; the envelope binds only the encrypted positions (see
  Decision 5), leaving the rest of the record malleable as Kafka normally permits.

## Settled decisions

1. **Two new payload-scope plugins, never variants of the masking plugins.** `FieldEncrypt` (produce-side)
   and `FieldDecrypt` (consume-side), each fused single-parse passes nesting in `ApplyTo`
   (`recordMember: recordValue`), sharing `manipulation-path-core`, the format bindings, the registry
   service and the coercion engine with the masking plugins. The KMS lifecycle (DEK mint/unwrap/cache,
   cipher selection, KEK custody, KMS-failure categorisation) never enters `AvroRedaction`/`ProtobufMask`.
   Payload scope — not record scope — because the header API plan removes the only blocker: a payload step
   can now emit (and strip) a header atomically with its member edit. Service caching is transparent to
   clients, so payload scope loses nothing to record scope here.
2. **Reuse `io.kroxylicious:kroxylicious-kms` unchanged (envelope encryption).** `Kms<K, E>` provides
   `generateDekPair` / `decryptEdek` / `edekSerde` / `resolveAlias`; the KMS sees DEK mint/unwrap only, never
   field plaintext. Wiring: a named service via a `ServiceFactory` plugin (pattern: `SchemaRegistryClientFactory`),
   consumed as `service:` like the registry client; dependency under the single Kroxylicious pin (ADR 0001).
   KEK: a dedicated per-feature KEK; alias resolved at startup to a stable key id (record-encryption pattern),
   or a pinned `keyId`. Test/IT: the in-memory Kroxylicious KMS provider.
   DEK discipline: cached DEK per KEK with an atomic 96-bit-counter nonce (the `Wrapping96BitCounter`
   construction — never random nonces at volume) and an enforced max-ops-per-DEK, reusing the
   record-encryption module's `DekManager`/`CipherManager`/`EncryptionDekCache` **as a dependency if packaging
   allows, else extracted into a small shared module in this repo** — never a hand-rolled third copy of the
   nonce counter.
3. **Single-blob envelope, not per-field AEAD.** The `(locator, value)` sequence is serialized once and sealed
   with one AEAD operation, producing one `(iv, ciphertext)`. One tag, one cipher setup per record, and the
   locators, entry count, per-field sizes and schema id all live inside the AEAD — invisible to anyone who
   cannot unwrap the DEK. Optional padding rounds the plaintext to a bucket to blunt size analysis.
   All-or-nothing semantics fall out of AEAD naturally (nothing partially applied). Per-entry tags were
   rejected: they buy neither access control (same DEK) nor correctness, only N tags of overhead.
4. **Envelope v1** (`kroxylicious.io/field-encryption`; binary; one occurrence per record in v1):

   ```
   cleartext:  0x01 version ‖ cipher-id (1B: 0x01 ChaCha20-Poly1305, 0x02 AES-256-GCM)
               ‖ edek-len varint ‖ edek (KMS serde bytes)
               ‖ iv (12B, counter-derived) ‖ ct-len varint ‖ ct
   inside AEAD (plaintext):
               member (1B: 0x01 = value) ‖ framing-schema-id varint   // == Payload.schemaKey() (2026-12-24 amendment)
               ‖ framing-flavor (1B: 0x01 avro, 0x02 protobuf)
               ‖ masked-digest (32B) ‖ count varint
               ‖ count × { locator-len varint ‖ locator utf8
               ‖ value-len varint ‖ value bytes }   // entries sorted by locator; canonical
               ‖ pad-len varint ‖ pad               // random padding; pad-len 0 when padding disabled
   AAD:        "kroxylicious/field-encryption/v1" ‖ (topic name iff topicBinding enabled)
   ```

   Cleartext reveals only: version, cipher id, the EDEK (KEK identity — inherent to envelope encryption), and
   the padded size. Everything security-relevant is inside the tag. `cipher-id` cleartext preserves
   algorithm agility; nonce length derives from it.
5. **`masked-digest` binds the envelope to *this record's* masked positions.** SHA-256 over the stored-order
   `(locator, masked-value-bytes)` pairs. Verified at unmask (recompute from the located masked values) before
   any apply. This kills transplant (entry copied to another record), cross-record replay, and
   unprivileged tampering with the masked literals themselves. Deliberately **not** a hash of the whole
   value: unrelated fields must survive downstream edits; binding them would be brittle, not secure.
6. **Schema-id pinning is mandatory.** The schema id and flavor travel inside the AEAD — sourced from the
   carried `Payload.schemaKey()` (2026-12-24 amendment), never from a frame parse. Unmask refuses
   to open/apply on mismatch (fail closed) unless the Proxy User configures an explicit allowlist. Position
   *type* is re-checked per entry via the registry artifact and the coercion engine before apply; a wrong-typed
   or missing position fails the record permanently. This is the only defense against
   "right path, right type, wrong field" under schema evolution, and it is required, not advisory.
7. **Overlapping selectors: first-capture-wins, never double-seal.** A position is encrypted at most once, in
   configured order, capturing the *pristine* value; entries de-duplicate on `(member, locator)`. Mask
   replacement remains last-write-wins, exactly as in the masking plans. AEAD-over-AEAD at one position is
   impossible by construction. Statically identical encrypted paths are rejected at startup; data-dependent
   overlap is resolved by the runtime dedupe, not errors.
8. **Verification order at unmask is strict and all-or-nothing**: strict bounded header parse → known
   version and cipher id → KMS unwrap (KMS unreachable → *temporary*; unknown/unusable KEK → permanent) →
   AEAD open (tag failure → permanent, record fails, nothing forwarded) → strict plaintext parse (count,
   locator and value bounds; no unpadded trailing garbage) → recompute and compare `masked-digest` → per
   entry: locate position, type-check, replace bottom-up. Any failure at any stage ⇒ whole record fails
   permanently; plaintext is never released unverified and never partially applied. Failure messages name
   locator and expected type only — never values (locator is configuration-derived; the project rule holds).
9. **Encrypt implies mask; masking is unchanged.** The mask literal is required on encrypted entries
   (`encrypt: true` + `with:`); the mask pass runs exactly as in the masking plans, on the same fused walk.
10. **The unmask step is an oracle; scope it like one.** `FieldDecrypt` decrypts whatever it is pointed at.
    The Proxy User gates the pipeline by topic/subject (`ApplyTo` chains, per-manipulation `when:`); every
    other consumer keeps the masked view. Docs and examples show least-privilege wiring and state plainly:
    if everyone runs unmask, nothing is protected.
11. **Idempotence.** A record already carrying the envelope header re-masks normally (mask literals are
    stable) but is not re-encrypted — `onAlreadyEncrypted: skip` (default) leaves the existing envelope
    intact; `fail` is available for strict pipelines. Re-entrant encryption would otherwise capture masked
    bytes and corrupt the round trip.
12. **Strip on success, keep on failure.** After a fully successful unmask, the envelope header is removed
    via `removeLastHeader("kroxylicious.io/field-encryption")` — the LIFO pairing the header API plan
    formalizes (unmask pipelines configured in reverse produce order unwind correctly). `stripHeader: false`
    keeps it for debugging. On any failure the header ops are discarded with the member (header API
    semantics), so the envelope survives for retry or inspection. `onAbsentHeader: pass` (default; the record
    proceeds still masked — the safe direction) or `fail`.
13. **Limits, enforced at seal time and parse time.** `maxEntries` (default 128) and `maxEnvelopeBytes`
    (default 64 KiB, including padding) bound the header; exceeding them fails the record permanently.
    `padTo: 0` (default; disabled) | bucket size in bytes; padding never pushes a record over the limit —
    encrypt fails instead. Both limits are parsed-side too (a hostile producer's envelope is rejected the
    same way).
14. **Failure mapping.** KMS unreachable/throttled on produce → temporary, record fails (never a mask-only
    fallback — protection must not silently downgrade). Tag/digest/coercion/duplicate-locator/version/
    schema-id/limit failures → permanent. Registry/framing failures as in the masking plans. `Payload.Null`
    passes through reference-identical (no envelope, no header); `Payload.Empty` fails closed.
15. **Metadata leakage accepted and documented.** Cleartext reveals version, cipher id, EDEK and padded
    envelope size only. Locators/count/sizes/schema id are inside the tag. Masked literals still hint mask
    positions (accepted residual; randomized literals are the determinism follow-up). The envelope tells a
    sophisticated reader "some fields are encrypted under this KEK" — that is inherent, not leakage to fix.
16. **One record, one envelope, one header occurrence in v1.** Multiple occurrences are rejected at unmask.
    A `member` byte inside the AEAD reserves key-member targeting; two `ApplyTo` blocks (key and value) would
    each need one — deferred, deliberately.
17. **Zero candidates anywhere in the schema ⇒ the artifact is poisoned (owner ruling, 2026-12-21; adopted
    family-wide).** The no-match path (a selector silently matching nothing ⇒ reference-identical plaintext flows)
    must never hide a dead selector — a typo'd path or a producer-side rename would otherwise flow secrets
    transparently while looking healthy. At the same boundary where the registry artifact is compiled and
    poison-cached (per `(schemaId, flavor)`), every configured selector is enumerated against the compiled
    schema (union/oneof explicit branch disjunctions; finite type graph; candidates over-approximated, never
    under — a truly-dead selector poisons, a possibly-dead one we fail to flag, benign direction).
    **Zero candidates ⇒ the artifact is poisoned permanently** — first record fails permanently naming the
    entry and the schema id; every later record under that id fails identically; with a pinned schema, the
    check runs at startup. Record-level absence of an optional selected position is normal and passes;
    poisoning only fires when *no* record under this schema could ever match. Failure messages name entry +
    schema id, never values. This is the same mechanism as the masking plans' and the domain-validation plan's
    (Decision 6 there); it is the last line keeping "encrypts a field that no longer exists" from being a
    silent data path.

## Plugin behaviour

### `FieldEncrypt` (payload-scope; nested in `ApplyTo`, `recordMember: recordValue`)

Mirrors `AvroRedaction`/`ProtobufMask` plumbing. `Payload.Null` ⇒ pass reference-identical (no header).
`Payload.Empty` ⇒ fail closed. `Present` ⇒ registry artifact (fetch-coalesced, compile-at-fetch, poison
cached per (id, flavor)) → parse with the artifact → the walk computes matches; per match the handler:

- if the matched entry has `encrypt: true`: encode the position's *pristine* value bytes with the value codec
  (below), stage a `(locator, bytes)` entry, then replace with the mask literal per coercion;
- else: plain mask replacement.

After the walk: if zero entries were staged, return the member reference-identical (no header ops; nothing
matched). Otherwise: entries sorted by locator → `masked-digest` over stored-order `(locator,
masked-value-bytes)` pairs → serialize plaintext → pad per `padTo` → seal once with a DEK from the per-KEK
cache (counter IV) → `appendHeader("kroxylicious.io/field-encryption", envelope)` → `Result.value` with the
re-encoded member (2026-12-24 amendment: `context.write` with the carried codec; the boundary `bytes()` call
re-frames with the same id). Envelope and member land in one `RecordEdit` (header API fold-on-`Value`
semantics) — apply or vanish together.

Config (v1): `service` (required, KMS named service), `kekAlias` *or* `keyId` (exactly one; alias resolved at
startup), `masks` (required, non-empty; entries are the masking plans' `{path, with}` plus `encrypt: true`;
`encrypt` requires `with`), `padTo` (default 0), `maxEntries`, `maxEnvelopeBytes`, `onAlreadyEncrypted`
(default `skip`), `topicBinding` (default `true`), `cipher` (default `CHACHA20_POLY1305`).

### `FieldDecrypt` (payload-scope; nested in `ApplyTo`, `recordMember: recordValue`)

Reads the envelope from `PayloadContext.headers()` (the pre-step snapshot — unaffected by its own ops).
`Payload.Null`/zero entries ⇒ per `onAbsentHeader`. Otherwise the strict verification order of Decision 8;
on success replaces each located position bottom-up (decode position value with the value codec → set into
tree), re-encodes, and — on the `Value` outcome — removes the envelope header iff `stripHeader` (default
true); the member edit and the strip land together. On failure: record fails permanently, no strip, no
plaintext anywhere.

Config (v1): `service` (required), `stripHeader` (default `true`), `onAbsentHeader` (default `pass`),
`allowedSchemaIds` (default: the envelope's own id only; explicit list opt-in for rolling upgrades).

### Value codec (the sharpest new piece)

Position values are carried as their *wire-encoded subtree bytes*, never a canonical logical encoding:

- **Avro**: encode/decode with `GenericDatumWriter`/`Reader` bound to the position schema carried through the
  walk (unions write the branch index; container positions — whole arrays/maps/records — encode via the same
  writer). Round-trip-safe, no canonicalization pitfalls.
- **Protobuf**: there is no public "encode just this field value" API. A small bounded recursive codec
  covers the `FieldDescriptor` kinds — varint/fixed32/fixed64 scalars (`bool`, all int widths with
  BigInteger for `uint64`, float/double), length-delimited (`string`, `bytes`, message, packed repeated),
  enum (declared symbol *or* explicit integer; proto3 open enums), repeated and map-entry containers, and
  message positions encoded as their own delimited message payload. Exhaustive unit matrix incl. duplicate
  map keys, unknown enum values, and `Any`-typed positions (opaque; whole-`Any` replacement only, consistent
  with the protobuf plan).

## Architecture and decisions

- **New module `manipulation-field-crypto`** (internal; README per AGENTS.md; threat model mandatory — this
  is the project's first module whose inputs include attacker-controlled *ciphertext*): envelope codec
  (serialize/parse/validate; golden vectors; parser fuzzing), value codecs (Avro, Protobuf), DEK cache +
  counter IVs, KMS named-service wiring shared by both plugins. No registry or plugin dependencies.
- **Dependency direction.** Plugins → `manipulation-field-crypto` + registry/format modules (like the
  masking plugins; framing itself is the head's — 2026-12-24 amendment); `manipulation-field-crypto` → KMS + `manipulation-path-core` only; path modules untouched.
  No SPI additions beyond the header API plan. No new edit types; the header API's fold is the only new
  member-edit capability used.
- **Capture needs no path-API change.** Encoding happens in the plugin's match handler (`Match.value()` +
  position schema already exposed by the path API) — `manipulation-path-core` is unchanged. The masking
  plans' re-encode and splice properties carry over verbatim; re-frame is the carried codec's job (2026-12-24
  amendment); no-match ⇒ reference-identical ⇒
  zero header ops.
- **Dependencies on record-encryption internals** (`DekManager`, `CipherManager`,
  `Wrapping96BitCounter`, `EncryptionDekCache`, `ResilientKms`): consumed as a dependency on
  `kroxylicious-record-encryption` if its packaging holds up, else extracted into this repo as a shared
  module — never copied sources. Resolve in task 1; if neither works, per-record DEK minting with counter
  IVs is the documented fallback (one AEAD op per record is far under usage limits, at the cost of KMS
  latency per record — acceptable only at low rates).
- **ADRs** (numbers at filing time, after the header API ADR): envelope format + AAD suite + masked-digest;
  topology (payload-scope under the header API vs record-scope fallback if that plan is rejected);
  schema-id pinning policy. README threat models for `manipulation-field-crypto` and both plugins rewritten
  for "unprivileged readers hold ciphertext and metadata".
- **Ordering guidance (docs):** unmask before any step that consumes the plaintext fields; encrypt after any
  step that requires them; never both in one pipeline direction. The plugins cannot prevent mis-ordering;
  the developer guide states it.

## Task breakdown (one PR each)

1. **`manipulation-field-crypto`** — envelope codec (golden vectors; fuzz; bounds) with `padTo` handling;
   Avro and Protobuf value codecs; DEK cache + counter IV wiring; in-repo `KmsServiceFactory` service plugin
   (or record-encryption dependency — resolve here); module + README (threat model) + fuzz/unit tests.
2. **`FieldEncrypt`** — plugin (`service`/`kekAlias`/`keyId` wiring, capture handler, envelope build,
   failure mapping, `onAlreadyEncrypted`, limits); the binding gains a schema-enumeration mode (for the
   artifact-build zero-candidate check; poison handling shared with the registry compile cache); unit tests:
   coercion interplay, overlap dedupe
   (first-capture-wins), limits, idempotence, null/empty, artifact poisoning on a zero-candidate selector,
   frame/registry failure mapping; IT scaffold with
   the in-memory KMS.
3. **`FieldDecrypt`** — plugin (strict verification order, bottom-up apply with position type checks,
   `removeLastHeader` strip on `Value` only, `allowedSchemaIds`, `onAbsentHeader`); unit tests: tag tamper,
   digest mismatch (masked-literal flip), transplanted entry, subset-dropped entry, wrong schema id,
   duplicate locator, oversize envelope, strip vs keep, absent header, KMS-down (temporary).
4. **IT + docs** — end-to-end through the proxy with the in-memory KMS (privileged consume round-trips;
   unprivileged consume sees masked, opaque envelope; replay/transplant rejected); proxy-user-reference
   entries; developer-guide note (ordering guidance; unmask-oracle scoping); ADRs; masking plans' "Non-goals —
   no field-level encryption" lines amended; SPI compatibility note (no change); final sweep; delete this
   plan in the closing PR.

## Acceptance criteria

- `$.card.number` with `encrypt: true` replaces in-tree with the mask literal **and** lands an envelope
  whose entries round-trip: unmask restores the pristine value at exactly that locator; record re-parses
  schema-valid both ways; framing schema id and message-index preamble unchanged.
- Fields selected by two overlapping selectors are sealed once (first-capture-wins), appear once in the
  envelope; mask replacement is last-write-wins; no position is double-sealed.
- No match ⇒ member reference-identical and **no header added** (asserted); a mask path absent anywhere in
  the schema poisons the artifact (first record permanent failure naming entry + schema id; a record lacking
  only an optional selected position passes).
- Envelope parse rejects: wrong version, unknown cipher id, bad tag, digest mismatch, trailing garbage,
  duplicate locators, count/bounds overflow, multiple occurrences (v1) — all permanent failures; record
  never forwarded.
- Tampering with any masked literal in the tree fails unmask (`masked-digest`); flipping one bit of the
  ciphertext fails the tag; an entry copied to a second record fails the digest on both.
- `padTo: 1024` yields ct lengths that are 1024-aligned buckets (assert); padding never exceeds limits.
- Re-encrypting an already-enveloped record (`onAlreadyEncrypted: skip`) leaves the original envelope
  intact; with `fail`, the record fails.
- Absent header on the unmask path passes the record through masked (default) or fails (config).
- Unmask strips the envelope header on success (default), keeps it on any failure, keeps it when
  `stripHeader: false`.
- KMS unreachable on produce fails the record *temporarily* (no mask-only fallback); unknown KEK fails
  *permanently*; registry failures map as in the masking plans.
- Failure messages name locator and expected type only — never payload values.
- IT proves both consume paths end-to-end through the proxy; unmasked bytes equal the pre-encrypt bytes
  modulo re-encoding.

## Open questions (deliberately deferred, not silently decided)

- `topicBinding` default (`true` binds AAD to topic name — replication to another topic breaks unmask; `false`
  for "ciphertext is portable, topic-agnostic"). Recommend default `true`, decide at ADR time.
- `padTo` default and whether a *minimum* pad should be mandatory (currently opt-in, bucket-rounded).
- `onAlreadyEncrypted` default (`skip` proposed; `fail` for strict environments).
- Member axis: enabling `key` (and possibly header-name-valued members) via the reserved member byte — and
  whether two `ApplyTo` blocks may then each add one occurrence (unmask dispatches on the member byte;
  multiple header occurrences become legal). v1 rejects it.
- Per-record fresh DEK as a supported mode (no cache; KMS latency per record) — document as a low-rate
  option, or forbid?
- Randomized mask literals and/or hiding mask positions entirely — the determinism follow-up; prerequisite
  for calling the metadata story "opaque".
- Partial/selective unmask under multiple KEKs (per-entry KEK tagging) — rejected for v1; revisit only with
  a concrete multi-domain requirement and a design that keeps one envelope.
- Cross-language unmask (non-JVM privileged consumers) — the format is stable; a spec doc matures when
  demanded.
