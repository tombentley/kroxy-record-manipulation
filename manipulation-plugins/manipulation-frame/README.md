# manipulation-frame

The framing pipeline for payload-scope steps: `SchemaResolution` resolves the schema identity at the head of the
pipeline — and parses nothing — and `Reframe` is the slim re-targeting step: a new target registry content id
(and optionally another encoding) for a member a resolving step has seen, with no registry I/O of its own unless
it is told to adopt a target entry. Everything behind the head is framing-free; the schema identity rides the
payload; the carried codec re-frames at the boundary.

## What this module does

`manipulation-frame` owns the plumbing that used to be inlined in every framed plugin: read the frame (magic byte
and big-endian int32 id, or a signed big-endian integer in a record header), obtain the schema (coalesced fetch,
compile at fetch, poison-cache — or, for a schema attached by configuration, read and compile a local file once at
configure time, or probe a registry reference at configure time), and hand down a pre-parse
`Payload.SchemaTagged` payload carrying the entry as its resolved schema. The readers downstream decode through the
carried entry — the registry is named only at the head, never again. `SchemaResolution` is the resolve step; two
configuration shapes (framed/registry, and configured schema) are documented in its class javadoc. `Reframe` is the
one step that changes what a
member is *targeting*: a different (pre-existing, pre-registered) registry content id under the same framing
family and (optionally) a different encoding. With no `targetService` it performs no registry I/O at all — the
carried entry rides on under the new id; with `targetService` it fetches the target entry at record time and
carries it in place of the carried one. It never converts the datum and never re-registers anything. Nothing else
in this module implements plugins; it is the home of the framing pipeline's head and of its opt-in re-targeting
step.

## Public API

**Internal to this project; deliberately unfrozen.** Built-ins are *configured, not linked against* — Proxy Users
reference them by implementation name in the proxy configuration, and nothing outside this repository consumes their
Java types. Not covered by the SPI-compatibility policy; may change in any release. Class javadocs carry the full
behavioural contract including configuration blocks (see `SchemaResolution` and `Reframe`); this README
points at them. The `Framing`/`FramedCodec` SPI types this module's shells implement are covered by the SPI surface
— see `manipulation-spi` and `manipulation-docs/spi-compatibility.adoc`.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-SR-05 (collaborates) | Fetch coalescing, compile at fetch, poison-cache and negative-cache behaviour are unchanged; a resolved member in a validation-only pipeline costs one fetch per id per cache lifetime, not per step. | `SchemaRegistryClient`; `SchemaResolutionTest#theFetchIsCoalescedAcrossCallers`, `anUnknownIdFailsPermanentlyAndIsCached`, `aPoisonedContentFailureIsCachedWithoutRefetching` |
| D8/D9 (plan-level) | Framing absent/malformed ⇒ permanent at the head; unknown id ⇒ permanent; registry transport failure ⇒ temporary (retriable); zero bytes ⇒ permanent; an already-resolved member ahead of this step ⇒ permanent naming the case; everything attributed to the failing step, member context added by `ApplyTo`; static messages only, code + locator, never payload content or schema text. | `SchemaResolutionTest` (every failure mode); class javadoc |
| UC-3 (collaborates) | Registry-framed, schema-conformant validation (the validation plugin lives in `manipulation-steps`). | `SchemaValidationIT` (`manipulation-it`) |
| NFR-SEC-01 | The `SchemaResolution` head performs no decode at all — every record byte the resolution step touches is bounded by the framing read (a magic byte, an id, a header). Decode is the readers' concern: the `ReadAvro` Avro pre-flight walk is always on (cannot be disabled for that step) and `avroMaxDecodedItems` caps declared element counts; the JSON parse is strict Jackson with its built-in streaming constraints. | `ReadAvro` (`manipulation-format-avro-generic`); `SchemaResolutionTest`, `ReadAvroTest` |
| D2 (plan-level) | A schema attached by configuration resolves without a frame and without a registry: file mode compiles the document at configure time (hard fail on any fault, bounded to 8 MiB, identity = content hash), registry-reference mode probes at configure time (permanent fault ⇒ fail configuration; transport fault ⇒ degrade to record-time fetch with a warning). | `SchemaResolutionTest` (configured-file and registry-reference shapes) |
| NFR-PERF-02 (collaborates) | Fetch and compile never run on the calling thread; record decode happens once per member, at the read step (`ReadAvro`/`ReadJson`); downstream steps reuse the carried tree through tag identity. | `ReadAvro`/`ReadJson`; `aFramedAvroMemberIsParsedExactlyOnceAcrossSteps` (format modules) |

Corrections recorded inline: (a) ADR 0027 (the framing-pipeline decision) says framing absence fails with
`SchemaConformanceException` — as built it is the same `PermanentTransformException` `ConfluentFraming.require`
throws inside the framed plugins (i.e. unchanged semantics, and it subclasses permanent); (b) non-conformance is
realised as `SchemaConformanceException` exactly where the artifact rejects the payload (the read step). The
framing-absence failure keeps the wire-format message it has always had.

## Threat model

**Trusted:** the Proxy User's configuration — including a configured schema file, read once at configure time and
bounded to 8 MiB — the proxy runtime, and every plugin on the classpath, first- and third-party — including the
compilers the framing code resolves artifacts from (the Proxy User owns the classpath; that ownership is the
project's accepted top-level risk). **Untrusted:** Kafka clients, the schema registry, and the record bytes.

| Threat | Mitigation |
|---|---|
| A tiny Avro payload declaring a huge array/map drives unbounded allocation when the member is decoded | The decode bound lives at the read step: the pre-flight walk is always on at `ReadAvro` and allocation-free; `avroMaxDecodedItems` (default 1,000,000; 0 disables) caps declared elements; depth caps at 1024 container levels |
| The registry serves a schema whose compiled artifact is hostile (pathological enum, deep nesting) or poison-but-immutable | Compile happens once per (id, flavor) at fetch time on the client's executor, never per record; a flavor that fails to compile is recorded on the entry and served as permanent failure forever; poisoned and negative entries are bounded by the LRU; JDK stack-depth bounds compiler recursion; bounding compile *cost* beyond that has **no mitigation** (accepted: the classpath is the Proxy User's) |
| Registry outage / 5xx storm → every record waits on HTTP | Fetches run on the client's executor (never the assembly thread); concurrent ids coalesce; transport failures are never cached — an outage surfaces as temporary failures immediately, not as a backlog |
| A header-framing member carries a wrong or absurd `idBytes` width, or an id wider than int32 | Width checked at binding time (4 or 8 only); an 8-byte id beyond int32 fails permanently naming the header — it cannot be resolvable by the int-id registry client, and pretending otherwise would be a silent mis-frame |
| A corrupt or hostile schema configured from a file breaks startup (or worse, the first record) | The file is read once at configure time, bounded (8 MiB); missing, unreadable, oversize, uncompilable or mismatched-compiler faults all fail configuration — the proxy never starts half-configured; failure messages name the file and the compiler, never the schema text |
| A registry reference whose registry is down at startup stops the proxy from starting | The configure-time probe degrades on transport faults (and probe timeouts) to record-time fetch with a warning — the registry being unreachable at startup must not stop the proxy; a *permanent* probe fault (unknown id, uncompilable schema) fails configuration instead |
| A Proxy User configures both `framing:` and `schema:`, or names a compiler that does not match the configured raw type | Mutually exclusive shapes refused at binding time; the compiler's raw type is checked against the configured `rawType` at configure time — naming mismatch fails startup, never the first record |
| A record flows through a pipeline with a resolving step ahead of this one, silently re-tagged with the configured schema | An already-resolved member (a `SchemaTagged` or a `Tree`) fails permanently naming the case — the step only ever accepts the member as it arrives from the wire; mis-wired pipelines fail closed, loudly |
| A pre-registered target id whose content differs from the source schema (registry migration gone wrong) | In the default mode the proxy takes the operator's content-identity assertion on trust — a mismatched target surfaces downstream as decode/validation failures. In the `targetService` mode the target entry is fetched and carried, so the re-encoded bytes are consistent with the target's schema; a target that cannot encode the carried datum fails permanently at the boundary. Unknown target ids are permanent, and the check needs a named `targetService` — without one there is no fetch to fail |
| `targetService` names a registry at a non-head step — the one deliberate exception to "the registry is only named on the head" | Explicit in the configuration; opt-in; the client is the shared, coalesced, cache-bounded one; fetch failures keep the permanent/temporary split (unknown id permanent, transport temporary); registration is never performed. Absent `targetService` the step names no registry at all and works in a registryless pipeline |
| A malicious producer relies on the proxy to decode what a consumer would reject | the read steps decode independently of downstream consumers; a payload that does not conform fails permanently at the reader, before any operating step sees non-conformant bytes; failure messages carry code + locator only |
| Steps behind the head are wrong about what they are looking at (wrong schema id in a tag, wrong tree) | Tag identity is codec-class-`==` + tag-key `equals` (the registry content id); a mismatch deopts to re-encode+parse — always correct, never corruption; a tree that does not fit the codec's `treeType` never enters this step's output |
| An edited member re-encodes into bytes a conforming reader cannot decode (a step corrupts the tree) | Re-encoding goes through the same shells the framing descriptor was written for; downstream `SchemaValidation` validates the carried Avro tree structurally (tree-typed conformance, `AvroSchemaParser#validate`) as a fail-closed backstop |
| Poisoned registry entry makes one hot id cost CPU per record | Whole-fetch content failures and compile failures are poison-cached per (id, flavor) for `negativeCacheTtl`; the in-flight future is itself the entry — a hot broken id costs one fetch per TTL |
| An unconfigured resolving step ahead of a framed step, present in the config but missing from the pipeline | Downstream framed steps fail permanently on every member with a message naming the missing step (fail closed, loud); demos document the required wiring |
| Header-framing member with a duplicated `__value_schema_id`-style header | First occurrence wins at the read (documented); the boundary rewrite rewrites <em>all</em> occurrences with the carried id, so the wire never carries a contradictory pair |

**Not a boundary:** the Proxy User's classpath owns behaviour for every flavor it loads — a third-party compiler
or shell replaces the shipped one for its (raw type, flavor) silently. Registry content that parses and compiles is
trusted to mean what it says; there is no signature or attestation of schema content. **Not a boundary:** the
header framing's `idHeader` names a header any plugin in the pipeline may read or edit; the wire header's bytes
are trusted only to be an id the boundary can re-encode.

## Architecture and decisions

- **Resolution is a built-in step, not a base class or a plugin interface.** One implementation; every resolved
  pipeline gets it by configuring it (`ApplyTo → Chain → SchemaResolution → …`). Validation-only and masking-only
  pipelines both work; no plugin-pair special cases.
- **The resolve head parses nothing.** `SchemaResolution` strips the framing (framed shape) or passes the wire
  bytes verbatim (configured shape), attaches the entry, and returns a pre-parse `SchemaTagged` payload — no
  decode, no artifact selection, no flavor ambiguity at this seam. Decoding is the readers' job, once per member.
  (The fused predecessor `Deframe` was removed; the readers are the only decode path.)
- **Two configuration shapes, exactly one required.** Framed/registry (`framing:` + `service:`, header-family
  `idHeader`/`idBytes`) and configured schema (`schema:` — `file:` + `rawType:` + `compiler:` compiled at
  configure time with a content-hash identity, or `service:` + `contentId:` probed at configure time and resolved
  by id at record time). A file-configured pipeline names no registry anywhere.
- **The payload carries the identity (`schemaId()`), not the frame.** Behind the head, a member is the unframed
  bytes plus the triple `schemaId()` / `rawSchemaType()` / `resolvedSchema()` riding the payload as one unit
  (the fetched entry included); the zero-marshalling rule (ADR 0011) does the rest — one fetch per id per cache
  lifetime.
- **The boundary re-frames via the carried codec; there is no terminal plugin.** `ApplyTo`'s existing
  `out.bytes()` call is the serialization boundary — encoding happens at most once, memoized; an unedited resolved
  payload returns the original buffer verbatim (no re-encode at all, for any format, for an unedited member).
- **Two framing families in this module.** `confluent` (the magic-byte envelope, Apicurio ccompat included by
  configuration) and `header` (header-carried id, signed big-endian integer, 4- or 8-byte width). The out-of-band
  descriptor minted for the header family rides pre-parse payloads so the boundary's header rewrite can re-emit
  the carried id uniformly across duplicates. Confluent Platform 8.1.1+ 16-byte schema GUID headers are a
  different framing family with a different registry API; serving them means a `manipulation-registry-confluent-guid`-style
  module (or an extension of the registry client), not a flag on this one. AWS Glue is out of scope; a
  `manipulation-framing-glue` module would bring its own shells, not modes here.
- **The read steps decode with the registry's artifact, not with the shell codec.** The artifact owns the bound
  (pre-flight walk, `avroMaxDecodedItems`); the shell owns the wire shape. The two never trade places.
- **`Reframe` is the one identity-changing step — slim.** It is explicit in the pipeline (it appears in the config
  as a plugin), re-tags the payload (same family, new target id), and changes nothing else — no byte-level
  rewriting of the datum; cross-format conversion is out of scope by design. With no `targetService` it performs
  no registry I/O: the carried entry rides under the new id (the operator asserts the pre-registered id refers to
  the same schema document), which is the registry-migration shape for a pre-registered, content-identical
  schema. With `targetService: <name>` it fetches the target entry at record time and carries it in place of the
  carried one (the sanctioned exception to naming the registry only on the head; registration is never
  performed). `targetId` binds as a wide JSON number — non-negative at binding; the signed-int32 range is
  enforced at record time, because the SPI mints signed-int32 `ContentId`/`GlobalId32` identities and every
  in-scope framing carries them. An unframed member has no framing to re-emit and is refused (encoding changes on
  unframed members are the writers' job — `WriteAvro`/`WriteJson`); a pre-parse member is refused naming the
  missing read step (this step never parses).
- **Failure mapping lives in one place.** Registry categorisation is unchanged from the inline version (fetch
  failures keep their permanent/temporary split; non-conformance is permanent; framing absence is permanent
  `PermanentTransformException`).
- **Dependency direction:** model ← framing ← frame ← plugins; format modules depend on framing, never the
  reverse. The shells (`ConfluentAvroGenericCodec` & co.) are one final class per (framing × encoding) with no
  logic of their own; they are never shaded or relocated (a shaded duplicate is a different class and silently
  deopts tag reuse — never corruption, but never desired either).
- **Original-bytes retention.** A resolved member may carry the member's original buffer (via
  `PayloadContext.writeFramed`, through the reader at the next hop): an unedited member's bytes are served
  verbatim — Avro byte-identical, JSON whitespace-exact.

## Using it

Configure by implementation name in the proxy YAML — see the class javadocs for the exact `config` blocks of
`SchemaResolution` and `Reframe` (slim: optional `targetId`, `encoding`, `targetService` — no
`service`, no `treeType`), and [manipulation-docs/proxy-user-reference.adoc](../../manipulation-docs/proxy-user-reference.adoc) for the
wiring (`SchemaResolution → Read → …` inside an `ApplyTo`'s `via:`).
`manipulation-frame` is unfrozen: configuration keys may gain additions; nothing here is a stable API surface for
plugins to link against.

## See also

- [manipulation-docs/proxy-user-reference.adoc](../../manipulation-docs/proxy-user-reference.adoc) — configuration reference
- [manipulation-docs/spi-compatibility.adoc](../../manipulation-docs/spi-compatibility.adoc) — the `Payload.schemaId()` / `framing()` surface
- `manipulation-spi` — the payload seam the shells plug into
- `manipulation-registry-confluent` — the wire primitives (`ConfluentFraming`, `HeaderFraming`) and the registry client
- `manipulation-steps` — `SchemaValidation`, the validation plugin that consumes resolved members
