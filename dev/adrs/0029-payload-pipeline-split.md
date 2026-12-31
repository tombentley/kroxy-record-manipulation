# 0029. The payload pipeline is split — resolve, read, operate, write; the fetched entry rides the payload

Status: Accepted (the merged module this ADR calls `manipulation-core` was renamed `manipulation-spi` in 2026-12-31; identifiers otherwise as written)
Date: 2026-12-30
Origin: `dev/plans/2026-12-payload-pipeline-split.md` (owner rulings settled 2026-12-29; implemented
2026-12-30 as PRs 1a–6 of that plan). Supersedes the `Deframe`/`SchemaRegistryValidate` core of ADR 0027
and keeps 0027's head/carry/boundary decisions; amends ADR 0023 (validation is tree-only, carried-entry
authoritative) and ADR 0016 (module rename only). 0027, 0023 and 0016 are amended in their status lines,
not rewritten

## Context

ADR 0027 fused three logically distinct stages into one built-in step (`Deframe`): frame strip, registry
resolution and parse. `SchemaRegistryValidate` was then nearly a second deframer — it re-fetched by id,
selected flavors and carried a byte-path fallback — because `Payload.Present` conflated unresolved bytes
with resolved-and-parsed trees, and untyped content forced every consumer to re-discover what it held.
Concretely, three things the fused head could not express:

- **Unframed, schemaless JSON** has no legitimate entry point — any JSON member must be deframed or fail
  closed. A schemaless JSON topic cannot be masked, validated or transformed at all.
- **Unframed-but-schemaful** payloads ("topic `foo` uses this Avro schema, topic `bar` that one") require
  a frame on the wire; there is no `schema: <file>` anywhere.
- **Downstream steps touch the registry** — or pretend they do not while carrying fallback wiring for
  members no correct pipeline produces. The schema id — the only link from member bytes to registry
  schema — left the framing layer nowhere.

One fetch per member at the head, zero downstream, and a parse shared across steps (ADR 0011's
zero-marshalling) were the goals; the fused head could not deliver them without splitting its cases.

## Decision

1. **`Payload` splits its `Present` case three ways.** The sealed hierarchy is `Null | Empty | Bytes |
   SchemaTagged | Tree`. Presence is orthogonal (`Null`/`Empty` unchanged); `Bytes` is the wire-shape
   case (framed or unframed member bytes); `SchemaTagged` = framing-stripped/unframed member bytes +
   the schema identity + (optionally) the fetched entry, pre-parse; `Tree` is the parsed, codec-tagged,
   memoizing-encode case. Every consumer case-splits on presence first, then on what it actually holds —
   never on a tag sniff. (Owner ruling D1.)
2. **`SchemaResolution` is the only step that touches the registry at record time**, and it does no parse.
   Two configuration shapes, exactly one required: (a) *framed* — `framing: confluent | header` (+ `service:`,
   `idHeader`/`idBytes` for `header`); per member the id is read from the frame, the entry is fetched
   (coalesced, compile-at-fetch, poison- and negative-cached exactly as today), and a `SchemaTagged`
   results. A malformed/absent frame fails permanently, the semantics `Deframe` had. (b) *configured
   schema* — a `schema:` block with exactly one source: `file:` (+ `rawType:` + `compiler:`, read and
   compiled at **configure time**; any fault fails startup) producing identity `FileSchemaId(rawType,
   sha256-hex)`, or `service:` + `contentId:` (**configure-time probe**: permanent fault fails
   configuration; transport fault degrades to record-time fetch with a warning — a registry outage must
   not stop the proxy). Wire bytes pass through verbatim; the identity rides the payload either way.
   (Owner rulings D2, D11, D12.)
3. **The `(SchemaId, entry)` pair is atomic and the carried entry is authoritative.** Retagging replaces
   both or neither; the boundary encodes with the carried entry as writer schema. A `Tree` whose declared
   identity is unframeable fails permanently at the boundary naming the step that produced the tree.
   Id-only payloads are unsupported; a third-party resolver producing one fails at the first consuming
   step like any malformed payload. (Owner rulings D3, A1/A2/A3.)
4. **Retagging is design-only in this change.** The SPI javadoc documents the pair invariant as the
   contract a schema-changing plugin relies on; no retag hook and no built-in retag plugin ship. `AvroRedaction`
   stays schema-preserving. (Owner ruling D4.)
5. **Identity is a typed, methodless-ish `SchemaId`** — an interface, value-semantic equality, `toString()`
   only (`ContentId(int)`, `GlobalId32(int)`, `FileSchemaId(rawType, sha256Hex)`; third parties may add
   their own). `Payload.schemaKey()` is renamed `schemaId()` (typed); the old accessor remains as
   `@Deprecated`, delegating. `rawSchemaType()` is an open, case-insensitive string token (`AVRO`, `JSON`,
   future `PROTOBUF`); no enum anywhere in dispatch — dispatch is by the loaded compiler for the token.
   (Owner rulings D5, A1/A3.)
6. **Open-format extensibility is a design constraint, not an aspiration.** A third-party format is its
   own compiler plugin + its own `Read<X>`/`Write<X>` (+ optionally its own framing family module). No
   switch on format tokens anywhere in the common core; the built-in readers dispatch by "the artifact
   the loaded compiler for this raw type produces". `PROTOBUF` is a future raw type, not a future enum
   constant. (Owner ruling D6.)
7. **Module map — existing modularization is not preserved.** `manipulation-core` (new; replaces
   `manipulation-records` + `manipulation-spi` + `manipulation-schema-model`) holds the record model,
   payload cases, service contracts, `SchemaId`/`TreeType`/`SchemaEntry`/`SchemaCompiler`/exceptions —
   and, because downstream steps no longer need a registry, `SchemaValidation`. It depends on nothing
   in-repo. `manipulation-framing-confluent` is renamed `manipulation-registry-confluent` (ccompat
   included; magic-byte int32 and header-carried 4/8-byte int ids — D13). `manipulation-frame` survives
   thin: `SchemaResolution` + a slim `Reframe`. `manipulation-format-json-jackson2` gains `ReadJson` +
   `WriteJson`; `manipulation-format-avro-generic` gains `ReadAvro` + `WriteAvro`.
   `manipulation-schema-registry` is dissolved. Everything else migrates by case rename only. (Owner
   rulings D7, E1/E2/E3.)
8. **Per-format Reads carry their own config classes.** `ReadJson` accepts `Bytes` (schemaless — the new
   capability) or `SchemaTagged` of raw type JSON; config is the Jackson feature-override maps applied on
   the shared strict mapper (never the validating artifact — validation belongs to `SchemaValidation`).
   `ReadAvro` requires `SchemaTagged` of raw type AVRO; optional `encoding` — `binary` (default) | `json` —
   names the member's *wire* encoding: `binary` decodes through the bounded validating artifact read
   (pre-flight walk always on; `avroMaxDecodedItems` moved here, default 1 000 000, `0` disables); `json`
   decodes through Avro's JSON decoder (no item-count bound exists for it). A configured/wire encoding
   mismatch fails as ordinary non-conformance, permanently.
   *As built: the wire encoding is a reader concern, never a resolver concern — the configured `schema:`
   block carries no `encoding` (the PR-2 sketch had one; it moved to `ReadAvro`).*
9. **`SchemaValidation` is `SchemaRegistryValidate` reworked** — tree-only, carried entry authoritative,
   **no `service:` parameter at all**: `Null` passes reference-identical; `Empty` fails permanently; a
   `Tree` validates via the entry's artifact (`entry.compiledAs(…, flavor)`) — JSON: the tree check;
   Avro: the tree-typed conformance check, allocation-free, no registry call, no re-parse. The whole byte
   path, `compilerDefaults`, the `avro.preFlightWalk` wiring and `schemaKey` are gone; `treeType` pin and
   the per-entry ambiguity failure remain. An absent entry or absent read step fails permanently naming
   it. (Owner ruling D9.)
10. **Writes are per-format and optional; the boundary is the default encoder.** `WriteAvro`
    (`encoding: binary|json`; `binary` default) and `WriteJson` (canonical strict encoder; no knobs)
    re-tag the carried tree with a writer codec — identity never retargeted; `WriteAvro{encoding: json}`
    is the Avro binary→Avro-JSON encoding migration (id unchanged). An unconfigured boundary encodes via
    the carried codec; an unedited member ships its original bytes verbatim. `Reframe` (kept in
    `manipulation-frame`) is slim: `targetId: <int>` (non-negative at binding, signed-int32 enforced at
    record time), optional `encoding`, optional `targetService:` — no typed-id parsing, no registration.
    Without `targetService` it performs **no registry I/O** (the carried entry rides under the new id);
    with it, the target entry is fetched at record time and carried in its place — the sanctioned
    exception to "the registry is named only on the head". (Owner rulings D10, B3/B4, E2.)
11. **Configured-schema compile is fail-fast; the registry-ref probe is degrade-gracious** (D11 above).
    File mode: any fault ⇒ `PluginConfigurationException` at startup. Registry-ref mode: configure-time
    fetch+compile; permanent fault ⇒ fail configuration; transport fault ⇒ warn and degrade to
    record-time fetch. (Owner ruling D11.)
12. **Header framing stays.** Magic-byte int32 and header-carried 4/8-byte signed big-endian ids remain;
    the out-of-band `Framing` descriptor rides `SchemaTagged`/`Tree`; `ApplyTo`'s boundary header-rewrite
    (stale occurrences rewritten uniformly, a removed header never re-injected) survives unchanged. GUID
    framing and AWS Glue remain out. (Owner ruling D13, Q5=b.)
13. **Failure taxonomy is unchanged.** Permanent (framing absent, unknown id, non-conformance, missing
    carried schema, fail-closed boundary) ⇒ `PermanentTransformException`/`SchemaConformanceException`;
    temporary (registry 5xx/unreachable) ⇒ `TemporaryTransformException`. `ApplyTo`'s memcmp `keep()`
    downgrade and its header-rewrite exemption continue to apply over the retained original bytes. (Owner
    ruling D14.)
14. **One fetch, one parse.** Resolution fetches once (coalesced; configure-time compile for file mode);
    the entry rides the payload; the Avro parse happens once, at `ReadAvro`; `SchemaValidation` never
    parses. The counting-codec test (`aFramedAvroMemberIsParsedExactlyOnceAcrossSteps`) is ported to the
    new shape as a build-enforcing contract; a counting `SchemaRegistryClient` around the pipeline pins
    one-fetch-per-member. (Owner ruling D16.)
15. **No `service:` on `SchemaValidation`/`ReadAvro`/`ReadJson`/`WriteAvro`/`WriteJson`.** The registry is
    only ever named on the head (and on `Reframe`'s optional `targetService`); two steps can never
    disagree about which registry they mean, and a fully configured registryless pipeline names no
    registry anywhere. (Owner ruling D15.)

## Consequences

- **Every framed configuration breaks until updated** — accepted (no release exists): ITs, demos and docs
  moved in the same change; the record-time failure names the new step; the migration table ships in the
  reference docs.
- **One fetch per member at the head, zero downstream** — pinned by a counting-client test; **one parse
  per member** — pinned by the ported counting-codec test.
- **SPI surface grew additively** — `Payload.Bytes`/`SchemaTagged`/`Tree`, typed `schemaId()` (with
  deprecated `schemaKey()`), `Payload#tree()`, `PayloadValidatingParser<T>`. `Payload.Present` and
  `framedBytes()` are deleted; exhaustive `switch` expressions over `Payload` name five cases.
  Pre-freeze; recorded in `docs/spi-compatibility.adoc` `[#pre-freeze-changes]`.
- **`manipulation-core` is a merge** of three modules — mechanical, no behaviour change; the plugin rework
  landed after it in the same plan.
- **Domain validators keep their own `service:`** — `AvroRedaction`/`AvroDomainValidation`/`JsonDomainValidation`
  re-resolve the carried id at record time by design (the fetch-path use case; this is why their
  `service:` stayed). Everything that *requires* a registry at the head names it on `SchemaResolution`
  only.
- **ADR 0027's head/carry/boundary decisions stand** — framing stripped once at the head, the identity
  rides the payload, the boundary re-frames via the carried codec, header framing is first-class,
  `keep()` by memcmp. What 0027 decided that did *not* survive: the single fused head (`Deframe` is
  deleted), resolve-by-id on the validator (no `service:` — the carried entry is authoritative), and
  `Payload.Present`. ADR 0023's validation semantics survive reworked onto the carried tree; the byte
  path and `compilerDefaults` are gone.
- `PROTOBUF` needs no SPI change to land later — a raw type token plus its own compiler and readers.
  There is nothing to preclude and nothing promised.

## Rejected alternatives

- **Keep the fused head** — cannot express unframed JSON, unframed-schemaful members, or one-fetch-zero-
  downstream; the parse could not be shared (the identity never left the framing layer). Rejected at plan
  review.
- **`SchemaRegistryValidate` keeps `service:` with a fetch fallback** — two steps naming registries
  disagree invisibly in half-migrated configs; the carried entry is authoritative or the pipeline is
  mis-wired, and mis-wiring must fail loudly naming the missing step, not silently work. (Owner ruling,
  open point 4 — drop.)
- **Schema swap on write** (re-encode against a different schema) — out of scope (C2); `Reframe` may target
  an existing id only. **Runtime registration** — out of scope (B4/C1); ensuring a registry *has* a schema
  is CI/operator tooling, and a later additive `Frame`-style step if ever.
- **Cross-format tree conversion** — out of scope; per-format Read/Write only.
- **GUID framing / AWS Glue** — out; different registry API / a future vendor module. Magic-byte int32 and
  header framing are the in-scope families.
- **`encoding:` on the resolver's `schema:` block** — the resolver attaches identity, not wire format;
  encoding moved to `ReadAvro`. (As-built correction to the PR-2 sketch.)
- **A `retag` SPI hook and a built-in schema-changing plugin** — design-only this change (D4); `AvroRedaction`
  stays schema-preserving until the hook lands as its own follow-up.
- **Typed-id parsing from configuration** (`framing: confluent, targetId: "ContentId:123"`) — `Reframe`
  binds a wide JSON number, non-negative at binding, signed-int32 enforced at record time; no stringly
  typed ids.
- **`Reframe` without a slim kept form / dropping it entirely** — kept by default ruling (plan open
  point 1); migration to a pre-registered id is a real need and registration remains out of scope.

## Notes (as built, recorded not silently copied)

- PR 2's sketch of `encoding:` inside the configured `schema:` block was misplaced — the wire encoding is a
  reader concern; it lives on `ReadAvro` (`binary` default | `json`). The resolver carries no encoding.
- PR 4 required two additive SPI members, landed with it and recorded in
  `docs/spi-compatibility.adoc`: `spi.payload.PayloadValidatingParser<T>` (the tree-typed check the carried
  artifacts implement) and `Payload#tree()` (the carried tree for the `Tree` case, without naming a codec
  class). The single-loaded-compiler ambiguity failure is kept, re-expressed per carried entry (an entry
  carrying more than one flavor, absent a `treeType` pin, fails permanently naming the candidates).
  Pipeline-level tests moved into `manipulation-filter`.
- PR 5 as built: `WriteAvro.encoding` is optional, defaulting to `binary`; an unframed member is always
  re-tagged (its carried encoding is unobservable); `WriteJson` binds an empty config and rejects unknown
  keys; `Reframe.targetId` binds wide (non-negative at binding, signed-int32 at record time);
  `treeType` is gone; without `targetService` no registry I/O happens at all.
- PR 6 as built: `Deframe` deleted; demos composition `SchemaResolution → ReadAvro/ReadJson`; the flagship
  demo splits AVRO and JSON across two topics (one pipeline names one read step); `missing-deframe.yaml`
  renamed `missing-schema-resolution.yaml`; all framed demos re-walked in the rig.
- Failure messages carry code + locator only; the `recordErrors` and log rules are unchanged.
- 2026-12-30 (owner-approved follow-up): the byte-path fallback in the fetch-path plugins is gone.
  `AvroRedaction`, `AvroDomainValidation` and `JsonDomainValidation` consume the carried tree (admissibility-gated via
  the entry's artifact); a byte-carrying non-tree member fails permanently naming the missing step; `service:`
  is dropped from all three — completing this ADR's "one fetch per member at the head, zero downstream"
  consequence, and superseding the "Domain validators keep their own `service:`" consequence above (the
  fetch-path plugins now hold no registry handle at record time, exactly as `SchemaValidation` does).
  `avroMaxDecodedItems:` moved wholesale onto `ReadAvro` (already its home); `JsonDomainValidation`'s `treeType:`
  is gone with it (the pin warning derives from the entry). The JSON edit plugins (`JsonPatchApplication`,
  `JsonPropertyDeletion`) re-tag edited members with the member's own framing shell — framing and identity ride
  an edit verbatim; they previously dropped both at the boundary. Unframed-member support (`SchemaResolution`
  configured-schema mode) works end to end in all three plugins for the first time; `AvroRedaction` gained
  `encoding: binary|json` for the unobservable unframed encoding.
