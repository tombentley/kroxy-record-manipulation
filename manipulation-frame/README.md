# manipulation-frame

The framing pipeline for payload-scope steps: `Deframe` strips the framing once, at the head of the pipeline, and
`Reframe` is the explicit format/schema change capability. Everything behind the head is framing-free; the schema
identity rides the payload; the carried codec re-frames at the boundary.

## What this module does

`manipulation-frame` owns the plumbing that used to be inlined in every framed plugin: read the frame (magic byte
and big-endian int32 id, or a signed big-endian integer in a record header), fetch the registry-compiled schema
(coalesced, compile at fetch, poison-cached), parse through a bounded artifact, and hand down a tree-backed payload
tagged `(ShellCodec, schema id)` and carrying the fetched entry as its resolved schema. `Deframe` is a new built-in payload-scope plugin; `Reframe` is the one step that
changes the member's target — a different schema id under the same family and encoding, or the same id under
another encoding. Nothing else in this module implements plugins; it is the home of the framing pipeline's head and
of its opt-in re-targeting step.

## Public API

**Internal to this project; deliberately unfrozen.** Built-ins are *configured, not linked against* — Proxy Users
reference them by implementation name in the proxy configuration, and nothing outside this repository consumes their
Java types. Not covered by the SPI-compatibility policy; may change in any release. Class javadocs carry the full
behavioural contract including configuration blocks (see `Deframe`, `Reframe`); this README points at them. The
`Framing`/`FramedCodec` SPI types this module's shells implement are covered by the SPI surface — see
`manipulation-spi` and `docs/spi-compatibility.adoc`.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-05 (collaborates) | Fetch coalescing, compile at fetch, poison-cache and negative-cache behaviour are unchanged; a deframed member in a validation-only pipeline costs one fetch per id per cache lifetime, not per step. | `SchemaRegistryClient`; `DeframeTest#theDefaultFetchIsCoalescedAcrossCallers`, `aPoisonedContentFailureIsCachedWithoutRefetching` |
| D8/D9 (plan-level) | Framing absent/malformed ⇒ permanent at the head; unknown id ⇒ permanent; registry transport failure ⇒ temporary (retriable); non-conformant ⇒ permanent; everything attributed to the failing step, member context added by `ApplyTo`; static messages only, code + locator, never payload content. | `DeframeTest` (every failure mode); class javadoc |
| NFR-PERF-02 (collaborates) | Fetch and compile never run on the calling thread; record decode happens once at the head; downstream steps reuse the carried tree through tag identity. | `Deframe`; `DeframeTest#aFramedAvroMemberIsParsedExactlyOnceAcrossSteps` |
| NFR-SEC-01 | The head's decode is bounded on the untrusted side: the Avro pre-flight walk is always on (cannot be disabled for this step) and `avroMaxDecodedItems` caps declared element counts; JSON parse is strict Jackson with its built-in streaming constraints. | `Deframe` (`parse` path); `DeframeTest` |
| UC-3 (collaborates) | Registry-framed, schema-conformant validation (the validation plugin lives in `manipulation-schema-registry`). | `SchemaRegistryValidateIT` (`manipulation-it`) |

Corrections recorded inline: (a) the 2026-12 framing-pipeline plan D1 says framing absence fails with
`SchemaConformanceException` — as built it is the same `PermanentTransformException` `ConfluentFraming.require`
threw inside the framed plugins (i.e. unchanged semantics, and it subclasses permanent); (b) plan D9's
"`SchemaConformanceException` at `Deframe`" is realised for *non-conformance* only, exactly where the artifact
rejects the payload. The framing-absence failure keeps the wire-format message it has always had.

## Threat model

**Trusted:** the Proxy User's configuration, the proxy runtime, and every plugin on the classpath — first- and
third-party — including the compilers the framing code resolves artifacts from (the Proxy User owns the
classpath; that ownership is the project's accepted top-level risk). **Untrusted:** Kafka clients, the schema
registry, and the record bytes.

| Threat | Mitigation |
|---|---|
| A tiny Avro payload declaring a huge array/map drives unbounded allocation at the head | The pre-flight walk is always on at this step and allocation-free; `avroMaxDecodedItems` (default 1,000,000; 0 disables) caps declared elements; depth caps at 1024 container levels |
| The registry serves a schema whose compiled artifact is hostile (pathological enum, deep nesting) or poison-but-immutable | Compile happens once per (id, flavor) at fetch time on the client's executor, never per record; a flavor that fails to compile is recorded on the entry and served as permanent failure forever; poisoned and negative entries are bounded by the LRU; JDK stack-depth bounds compiler recursion; bounding compile *cost* beyond that has **no mitigation** (accepted: the classpath is the Proxy User's) |
| Registry outage / 5xx storm → every record waits on HTTP | Fetches run on the client's executor (never the assembly thread); concurrent ids coalesce; transport failures are never cached — an outage surfaces as temporary failures immediately, not as a backlog |
| A header-framing member carries a wrong or absurd `idBytes` width, or an id wider than int32 | Width checked at binding time (4 or 8 only); an 8-byte id beyond int32 fails permanently naming the header — it cannot be resolvable by the int-id registry client, and pretending otherwise would be a silent mis-frame |
| A malicious producer relies on the proxy to decode what a consumer would reject | The head decodes independently of downstream consumers; a payload that does not conform fails permanently before any step that would act on it; failure messages carry code + locator only |
| Steps behind the head are wrong about what they are looking at (wrong schema id in a tag, wrong tree) | Tag identity is codec-class-`==` + tag-key `equals` (the registry content id); a mismatch deopts to re-encode+parse — always correct, never corruption; a tree that does not fit the codec's `treeType` never enters this step's output (the tree produced here <em>is</em> the artifact's datum) |
| An edited member re-encodes into bytes a conforming reader cannot decode (a step corrupts the tree) | Re-encoding goes through the same shells the framing descriptor was written for; downstream `SchemaRegistryValidate` validates the carried Avro tree structurally (tree-typed conformance, `AvroSchemaParser#validate`) as a fail-closed backstop for anything the encoder lets through — including the `int32` wrap and fractional-`int` truncation the writer permits silently |
| Poisoned registry entry makes one hot id cost CPU per record | Whole-fetch content failures and compile failures are poison-cached per (id, flavor) for `negativeCacheTtl`; the in-flight future is itself the entry — a hot broken id costs one fetch per TTL |
| An unconfigured `Deframe` ahead of a framed step, present in the config but missing from the pipeline | Downstream framed steps fail permanently on every member with a message naming the missing step (fail closed, loud); demos document the required wiring |
| Header-framing member with a duplicated `__value_schema_id`-style header | First occurrence wins at the read (documented); the boundary rewrite rewrites <em>all</em> occurrences with the carried id, so the wire never carries a contradictory pair |

**Not a boundary:** the Proxy User's classpath owns behaviour for every flavor it loads — a third-party compiler
or shell replaces the shipped one for its (raw type, flavor) silently. Registry content that parses and compiles is
trusted to mean what it says; there is no signature or attestation of schema content. **Not a boundary:** the
header framing's `idHeader` names a header any plugin in the pipeline may read or edit; the wire header's bytes
are trusted only to be an id the boundary can re-encode.

## Architecture and decisions

- **Deframing is a built-in step, not a base class or a plugin interface.** One implementation; every framed
  pipeline gets it by configuring it (`ApplyTo → Chain → Deframe → …`). Validation-only and masking-only pipelines
  both work; no plugin-pair special cases.
- **The payload carries the identity (`schemaId()`), not the frame.** Behind the head, a member is unframed bytes
  plus a tag and the triple `schemaId()` / `rawSchemaType()` / `resolvedSchema()` riding the payload as one unit
  (the fetched entry included); the zero-marshalling rule (ADR 0011) does the rest: one parse per member across the chain.
- **The boundary re-frames via the carried codec; there is no terminal plugin.** `ApplyTo`'s existing
  `out.bytes()` call is the serialization boundary — encoding happens at most once, memoized; an unedited
  deframed payload returns the original buffer verbatim (no re-encode at all, for any format, for an unedited
  member).
- **Two framing families in this module.** `confluent` (the magic-byte envelope, Apicurio ccompat included by
  configuration) and `header` (header-carried id, signed big-endian integer, 4- or 8-byte width). The Confluent
  Platform 8.1.1+ 16-byte schema GUID headers are a different framing family with a different registry API;
  serving them means a `manipulation-framing-confluent-guid`-style module (or an extension of the registry
  client), not a flag on this one. AWS Glue is out of scope; a `manipulation-framing-glue` module would bring
  its own shells, not modes here.
- **`Deframe` decodes with the registry's artifact, not with the shell codec.** The artifact owns the bound
  (pre-flight walk, `avroMaxDecodedItems`); the shell owns the wire shape. The two never trade places. The
  16-byte GUID framing note applies equally to decoding bounds if it ever lands.
- **`Reframe` is the one identity-changing step.** It is explicit in the pipeline (it appears in the config as a
  plugin), re-tags the payload (`(ShellClass, targetId)`), and changes nothing else — no byte-level rewriting of
  the datum; cross-format conversion is out of scope by design.
- **Failure mapping lives in one place.** Registry categorisation is unchanged from the inline version (fetch
  failures keep their permanent/temporary split; non-conformance is permanent; framing absence is permanent
  `PermanentTransformException` — the same type `ConfluentFraming.require` threw before this module existed).
- **Dependency direction:** model ← framing ← frame ← plugins; format modules depend on framing, never the
  reverse. The shells (`ConfluentAvroGenericCodec` & co.) are one final class per (framing × encoding) with no
  logic of their own; they are never shaded or relocated (a shaded duplicate is a different class and silently
  deopts tag reuse — never corruption, but never desired either).
- **Original-bytes retention.** A deframed payload may carry the member's original buffer (via
  `PayloadContext.writeFramed`): an unedited member's bytes are served verbatim — Avro byte-identical, JSON
  whitespace-exact. An edited member re-encodes once. `unframedBytes()` slices any re-encode at the framing
  prefix, so a conformance re-decode (the fallback for a member that is not one of ours) works identically
  before and after edits — and an edited member whose carried tree a step corrupted is caught by tree-typed
  conformance at `SchemaRegistryValidate`.

## Using it

Configure by implementation name in the proxy YAML — see the class javadocs for the exact `config` blocks of
`Deframe` and `Reframe`, and [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) for the wiring
(`Deframe → SchemaRegistryValidate → …` inside an `ApplyTo`'s `via:`). `manipulation-frame` is unfrozen:
configuration keys may gain additions; nothing here is a stable API surface for plugins to link against.

## See also

- [docs/proxy-user-reference.adoc](../docs/proxy-user-reference.adoc) — configuration reference
- [docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) — the `Payload.schemaId()` / `framing()` surface
- `manipulation-spi` — the payload seam the shells plug into
- `manipulation-framing-confluent` — the wire primitives (`ConfluentFraming`, `HeaderFraming`) and the registry client
- `manipulation-schema-registry` — the validation plugin that consumes deframed members
