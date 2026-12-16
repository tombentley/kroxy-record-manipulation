# Plan: the record-manipulation filter as a standalone project

Status: single plan of record for building the record-manipulation filter. Synthesizes
and supersedes `../kroxy-dm/plan-spi.md` (SPI v1 sketch),
`../kroxy-dm/plan-spi-layers.md` (SPI v2, two-layer sketch — the design baseline used
here) and `../kroxy-dm/plan-allocation.md` (memory-accounting design), together with
the still-pertinent findings from the original architecture review. Sections 8 and 9 map
the source material onto this plan. The explorative work this plan is based on lives in
`../kroxy-dm` (branch `record-manipulation-plans`). The former single P14 (hardening, docs,
release) was split into P14–P19 on 2026-12-10; the release content was deferred (see §5).

The project implements a Kroxylicious **filter plugin** plus its **own SPIs** for
record manipulation: per-record transforms, composable payload transforms (one per record member),
and bounded resource usage. It requires **no changes to `kroxylicious-runtime` or
`kroxylicious-api`** (see §2).

---

## 1. Goal and scope

Deliver a production-usable Kroxylicious filter, `manipulation`, that rewrites Kafka
records in flight — masking, header injection, recompression, record encryption
groundwork, signing groundwork — as an ordered pipeline of single-purpose plugins, with:

- a small, deliberately layered SPI for plugin developers (L1 record scope, L2 payload
  scope; L0 engine is framework-internal but public Java API),
- a config surface a Proxy User can read in one sitting,
- fail-closed correctness (nothing partial, ever) with an explicit, direction-validated
  error policy,
- a hard, observable bound on memory attributable to record processing, so
  over-subscription throttles clients (paused socket reads) instead of OOM-ing the proxy,
- a real integration-test suite against a real proxy and a real Kafka cluster,
- a minimal set of genuinely useful plugins proving the SPI is fit for purpose:
  L1 header injection, and L2 JSON (Jackson) property removal by JSONPath and, as a
  stretch, RFC 6902 JSON Patch.

Explicitly out of scope for now: record encryption/decryption or KMS integration
(needs a KMS decision), schema-registry integration beyond the fingerprint SDK hooks,
Avro/Protobuf format plugins (JSON proves the L2 layer; more formats follow the same
shape), named pipeline templates (`Pipeline`), share-fetch beyond smoke tests, and any
change to Kroxylicious itself.

## 2. Out-of-tree feasibility (confirmed)

**Claim verified: nothing in this plan requires modifications to `kroxylicious-runtime`
or `kroxylicious-api`. The filter is a normal Kroxylicious plugin, loadable from an
external jar on the proxy's classpath.**

What the plugin relies on, and where it lives (all in published artifacts):

- **Plugin discovery** — `ServiceBasedPluginFactoryRegistry` discovers `@Plugin`-annotated
  implementations via `ServiceLoader` on the SPI interface; the jar carries
  `META-INF/services/io.kroxylicious.proxy.filter.FilterFactory`. External jars on the
  proxy classpath are picked up. Plugin names resolve from class simple/FQ names.
- **`kroxylicious-api`** — `FilterFactory`, `ProduceRequestFilter`, `FetchResponseFilter`,
  `ShareFetchResponseFilter`, `FilterContext`, `RequestFilterResult(Builder)` /
  `ResponseFilterResult(Builder)` (including `shortCircuitResponse` for KIP-467-style
  produce short-circuits — usage precedent: `kroxylicious-record-validation`),
  `FilterDispatchExecutor` (the filter-dispatch thread abstraction),
  `io.kroxylicious.proxy.filter.metadata.TopicNameMapping` (topic-id → name resolution
  for KIP-951 produce / KIP-516 fetch), generated message classes
  (`io.kroxylicious.kafka.common.message.*`), and the record model
  (`io.kroxylicious.kafka.common.record.internal.*`).
- **`kroxylicious-identity-api`** — `io.kroxylicious.identity.{Identity,Principal,Subject}`.
- **`io.kroxylicious.testing:testing-junit5-extension`** (published separately by the
  kroxylicious project, currently `0.16.0`) — spins up a real Kafka cluster and a real
  Kroxylicious proxy in-process for integration tests, with our plugins on the test
  classpath (this is how kroxylicious's own filter ITs run).
- **`kroxylicious-filter-test-support`** — `MockFilterContext` etc. for unit tests; if
  its published artifact isn't reusable as-is, a minimal equivalent is vendored into the
  test sources (Apache-2.0), not copied into the shipped jars.
- **Flow control** — the memory-budget design (P9, Layer A) relies on the runtime's
  existing `FilterHandler.handleDeferredStage` behaviour: when a filter's returned
  future is not done, `autoRead(false)` pauses the inbound channel until completion,
  with a fixed ~20s timeout (expiry → connection closed). This is runtime *behaviour*,
  not a public API, and every async kroxylicious filter (record-encryption included)
  already depends on it. No new machinery is needed in the proxy.

Caveats a separate project must accept (all manageable, none blocking):

1. **Internal APIs are consumed.** `io.kroxylicious.kafka.common.record.internal.*`,
   `...common.utils.ByteBufferOutputStream`, and the generated message classes are
   public but explicitly *internal* packages with no stability promise. The engine
   (`manipulation-records`) is built directly on them, so the build pins a
   `kroxylicious.version` (e.g. `0.25.x`) and CI builds against the exact version the
   deployment uses. This is the one coupling that can break on upgrade — budget for it.
2. **The dispatch-thread model is contractual only by documentation.** The filter and
   plugins must never block the filter-dispatch thread; all acquisition is async. This
   is a documented convention (see `FilterDispatchExecutor`), enforced here by review,
   not by the runtime.
3. **Empty/abandoned upstream branches are not inherited.** The investigation code in
   the investigation code in `../kroxy-dm` is deleted or ignored; the engine is *ported* into this
   project (Apache-2.0, Kroxylicious Authors copyright retained, attribution in
   headers), with the fixes described in §5 P2/P3 applied during the port.

Artifact/group naming is a placeholder: `io.recordmanipulation` (group), module names
as below. Renaming later is mechanical.

## 3. Design summary (what the SPIs look like)

**Namespaces after the 2026-12-15 restructure (supersedes references below):** the contracts were nested — `io.github.tombentley.kroxylicious.manipulation.spi.record` (L1), `io.github.tombentley.kroxylicious.manipulation.spi.payload` (L2) and `io.github.tombentley.kroxylicious.manipulation.spi.error` (the sealed failure model); `HeaderView` (the `ResolvedRecord` header element) lives in `manipulation.records` and is used by the engine and both scopes; the engine's `RecordTransform` is now `RecordEditor`. Where this document names an old path, read it against that layout.

Two layers with deliberately asymmetric SPIs, plus an internal L0 engine. Everything is
the edit model — **views in, edits out** — so byte-splicing of unedited records, the
pristine whole-batch copy, and header-only rewrites all fall out for free.

```
L0  manipulation-records    views & edits, encoder, async bounded-window driver.
                            Framework-owned. Ported engine + fixes.

L1  manipulation-spi        (spi.record pkg)  Record scope, whole-record power, async:
                            RecordTransformService + RecordTransform returning
                            the StepOutcome union (StepEdit | StepFailure).
                            Signing, header injection, framing, record
                            encryption, per-record authz, fetch-side drop.

L2  manipulation-spi        (spi.payload pkg)  One record member in, one out, bytes as
                            the seam currency: PayloadTransform(Service),
                            immutable self-describing Payload, PayloadCodec
                            (+ zero-marshalling rule). Masking, record member
                            encryption, redaction, format conversion.
                            (Merged into `manipulation-spi` pre-freeze;
                            references Subject — one kroxylicious type,
                            added in S5 — and manipulation.records.HeaderView,
                            the unified header type, in-project.)
```

Principles (carried from `../kroxy-dm/plan-spi-layers.md`):

1. The engine's edit model is the shared vocabulary; nothing mutates a shared record
   in place; composition is ordered application, not a type-level pipe (`RecordEdit.andThen`).
2. Expensive setup happens once at `configure()` on the startup thread; fail fast there.
3. SPIs are published reluctantly, frozen promptly, versioned semver from the first release.
4. Every flexibility knob is paid for either inside a plugin (private grammar) or in a
   single named framework device (`ApplyTo`, the only cross-layer device). The framework
   grammar itself stays O(1) — no programming language in YAML.
5. Fail-closed everywhere: any stage failure → whole partition transform fails →
   request/response fails → connection closed (or, for `onError != fail`, the explicit
   per-direction policy; §4.4). Nothing partial is emitted.
6. Javadoc is the contract with API clients — it is never documentation of the
   implementation, and it never references the plan (no phase numbers, no layer
   shorthand): docs ship as standalone reference and must make sense to a reader who has
   read none of the planning documents. Document only what a caller must know to use an
   API correctly (including, where useful, what they must NOT assume); everything else
   lives in regular comments or nowhere. Fewer documented promises = more freedom to
   change later. Unspecified behaviour is unspecified on purpose.

### Terminology (binding on docs, code, config and log messages)

A **record member** is one of the record's key, its value, or one of its headers — the unit the
record scope rewrites and the unit the payload scope applies a step to. The bare word *field* is
never used for a record member, because payload formats have fields (or properties) of their own
and the two meanings must never be confusable. Qualified uses are fine, following the construct's
own vocabulary: *schema field* (Avro/Protobuf), *property* (JSON — matching JSON Schema; RFC 8259
says "member"), *batch header field* / *message field* (Kafka wire formats), *instance field*
(Java), *config field* (filter configuration). Accordingly: the L0 engine uses `MemberEdits` /
`members()`, the L2 SPI says "record member", the JSON plugins speak of removing properties
(`JsonRemoveProperties`), and no javadoc, plan section, config key or log message uses "field"
unqualified. When a source document or upstream codebase uses "field" for a record part,
normalize to "record member" on the way in; never introduce the bare word for a new construct.

### 3.1 L0 engine essentials (port + fix)

Views (`BatchView`, `RecordView`), edit types (`RecordEdit`, `BatchEdit`,
`MemberEdits`, `HeaderEdits`), encoder (`RecordFrames`/`BatchEncoder`), and the async
`AsyncTransformDriver` with `TransformOptions` (window size W, assembly executor).

Changes relative to the investigation code, applied during the port (phase P2/P3):

- **Delete** the synchronous `RecordTransform` interface and `apply*` terminals.
  Synchronous = `completedFuture`; the driver already streams completed stages inline.
  (The surviving async engine interface is now named `RecordEditor`; it is *not* the SPI
  step type — see the namespace note above.)
- **Issue-gate fix**: `step()` gates opening a new batch on `issued - emitted >= window`
  but issues records of an *open* batch unconditionally; gate per-record issuing too.
  After this, W is a real bound on in-flight transforms rather than "W + whole batch".
- **`TransformOptions` javadoc** corrected to state the honest bound (W + decoded batch).
- **`RecordFrames.of`** type check with a clear message (no silent `ClassCastException`).
- **Batch ordinal**: `BatchView` exposes the batch's ordinal within the partition's
  batch iteration (0-based, in wire order). Free to carry from the start; used for
  diagnostics. It is *not* what KIP-467 `recordErrors` carries — see §4.4 (P8).
- **Decode-time caps** are added in P9, not in the port itself.
- The encoder's double decompression (`BatchEncoder.decompressedBlock` `readAllBytes`
  on top of the iterator's already-materialized records) is documented, accounted for by
  the decode-time cap, and left functionally unchanged this iteration (P9 notes it; an
  optimization to thread the already-decoded block through is listed as a follow-up, not
  part of the port).

### 3.2 L1 — record scope SPI (`manipulation-spi`)

```java
public interface RecordTransformService<C> {
    /** Configure at startup. Throw PluginConfigurationException to fail startup. */
    RecordTransform configure(C config, TransformInitializationContext context);
    default void close(RecordTransform created) {}
}

@FunctionalInterface
public interface RecordTransform {
    CompletionStage<StepOutcome> transform(StageInput input);
}

public interface StageInput {
    BatchView batch();             // e.g. "am I in a transactional batch?"; batch ordinal
    RecordView original();         // bytes as read from the wire, untouched
    StepOutcome pending();         // pipeline result so far (keep()-equivalent = StepEdit(keep()))
    ResolvedRecord resolved();     // original + pending applied; encoder-identical resolution
}

public record ResolvedRecord(@Nullable ByteBuffer key, @Nullable ByteBuffer value,
                             List<HeaderView> headers, long timestamp) {}
// (illustrative; lives in manipulation-records as RecordEdit.resolve()'s return type;
//  HeaderView likewise lives in manipulation-records and is the one header type used
//  by the engine and both SPI scopes)

public sealed interface StepOutcome permits StepEdit, StepFailure {}
public record StepEdit(RecordEdit edit) implements StepOutcome {}
public record StepFailure(TransformException cause, int stepIndex, String pluginName)
        implements StepOutcome {}
```

Semantics (contract, enforced at the pipeline boundary and in review):

- **Ordering**: config order is significant. `StepEdit` composes via
  `edit.andThen(newEdit)` — scalar last-writer-wins (key, value, timestamp); header
  patches concatenate in call order; a later `REPLACE_ALL` supersedes earlier header
  state.
- **Every stage always executes**, even after an earlier `StepFailure`; default stages
  propagate an incoming `StepFailure` untouched. This makes decorators uniform: any
  stage may absorb. First absorber wins; if none absorbs, the terminal `onError` policy
  applies (§4.4). Absorb precedence: any-position decorators see upstream failures.
- **Drop rule**: the engine cannot see direction, so `StepOutcome` may carry
  `RecordEdit.drop()` only in fetch-direction pipelines; the filter constructs pipelines per
  direction and rejects drop-emitting stages on `INTO_CLUSTER` (fail-closed, one check
  in the pipeline loop).
- **Threading**: `configure` on the startup thread; `transform` invoked on the assembly
  executor; the returned stage may complete on any thread (the driver marshals
  completions onto the assembly executor); `StageInput` is per-record, single-threaded
  within the pipeline.
- **Window accounting**: per record across the whole pipeline, not per stage — a five-stage
  pipeline occupies one in-flight slot.
- **Errors**: a stage throwing, or completing exceptionally, or propagating
  `StepFailure` fails the partition atomically (subject to `onError`); attribution
  (step index + plugin name) travels on `StepFailure`.

### 3.3 L2 — payload scope SPI (`manipulation-spi`, `spi.payload` package)

```java
public interface PayloadTransform {
    /** Bytes in / bytes out. Never sees null (the bridge skips absent record members). */
    CompletionStage<Payload> apply(Payload member, PayloadContext context);
}
public interface PayloadTransformService<C> {
    PayloadTransform configure(C config, TransformInitializationContext context);
    default void close(PayloadTransform t) {}
}

public final class Payload {
    public static Payload ofBytes(ByteBuffer bytes);
    public ByteBuffer bytes();              // forces encode; memoized
    <T> T as(PayloadCodec<T> codec);        // zero-marshal iff tag-compatible
}

public interface PayloadCodec<T> {
    CodecTag tag();
    T read(ByteBuffer bytes);
    ByteBuffer write(T tree);
    default Class<T> treeType() { ... }
}
public record CodecTag(String codecId, @Nullable Object schemaKey) {}
// schemaKey: registry contentId (long) when the payload carries one, else an
// SDK-canonical fingerprint (Avro: structural schema hash; Protobuf: hash of
// FileDescriptorProto bytes; JSON: null — schemaless). All computed once at configure().

public interface PayloadContext {
    <T> T read(Payload p, PayloadCodec<T> codec);
    <T> Payload write(PayloadCodec<T> codec, T tree);   // lazy — never encodes eagerly
}
```

The zero-marshalling rule:

```
read(p, codec):
    if p carries a tree whose tag.codecId == codec.tag.codecId
            && Objects.equals(tag.schemaKey)
            && codec.treeType().isInstance(tree):
        return tree                            // zero marshalling
    return codec.read(p.bytes())               // encode (if p was a tree) + one parse
```

- `write` never encodes eagerly; the last stage materializes once (the bridge calls
  memoized `bytes()`). Identity-equal input/output short-circuits to `keep()`,
  preserving the pristine splice path.
- Reader ≠ writer schema ⇒ tags differ ⇒ one honest re-encode. Fallback is always
  correctness-preserving; slow paths are only ever *slower*, never wrong.
- Wire bytes are read-only slices into the record block (zero-copy). Trees are shared,
  mutable, and must **never be retained past the stage call** or handed to another
  thread. No buffer pooling in v1.
- Byte-oriented stages (compress, HMAC, base64) call `p.bytes()` and return
  `Payload.ofBytes(...)` — worst case one encode, usually best-case.
- Cross-format translation at the seam is unsupported; it fails loudly inside `read`
  with a legible message, or belongs in a mapping plugin.
- **Deliberately not in the L2 SPI**: tree-typed pipelines composed by the framework
  (`ReadJson → Op…Op → WriteJson`), `BatchView`/record access, schema-resolution policy
  (plugins resolve eagerly at `configure()` or via an injected shared cache).

The **bridge** — `ApplyTo`, the only cross-layer device and an L1 plugin shipped by the
framework (`manipulation-filter`):

```yaml
steps:
  - plugin: ApplyTo
    config:
      recordMember: recordValue # recordKey | recordValue | headersWithKey(x-trace-id) — closed enum; header = exact name
      onAbsentMember: skip      # skip | fail | clear   (default: skip)
      via:                      # L2 plugin, resolved + instanceof-checked at startup
        plugin: JsonRemoveProperties
        config: { remove: ["$.card.cvv"] }
```

Nesting is one level deep. L2 plugins are never addressed directly from `steps:`.
Payload-internal op lists are plugin config, invisible to the framework. L2 gets no
record context (no topic/direction/subject); context-dependent work lives in the L1
wrapper around the call. The bridge handles null/absent itself; L2 never sees null.

**Codec-uniformity lint**: bridge computes the `via:` chain at startup; plugins may
optionally expose `PayloadCodec<?> codec()`; startup warns on family mismatch and the
runtime increments `payload.transcodes{from,to}` so the slow path is observable.
Lint only — correctness never depends on it.

### 3.4 Config shape (what the filter config becomes)

```yaml
config:
  onError: { policy: fail }          # filter default; overridable per manipulation
  services:                          # unchanged pattern: name → ServiceFactory
    - { name: registry, type: SchemaRegistryService, config: { url: ..., fingerprintCacheSlots: 256 } }
    - { name: kms,      type: VaultKmsService,       config: { ... } }
  manipulations:
    - when: { direction: INTO_CLUSTER, inTopic: { withName: orders } }
      then:
        compressionType: zstd        # batch axis — preserve (default) | none | gzip | snappy | lz4 | zstd; wired or rejected at startup, never silently dropped
        shiftTimestampBy: 5m
        steps:                       # record axis — ordered pipeline
          - plugin: InjectHeader
            config: { key: x-trace-id, value: "00-abc-01" }
          - plugin: ApplyTo
            config:
              recordMember: recordValue
              via: { plugin: JsonRemoveProperties, config: { remove: ["$.card.cvv"] } }
        onError: { policy: respond }  # optional; overrides filter default
```

Choice-of-representation rules: `onError` is always a map (`policy` is the only
discriminant; `{INVALID_RECORD, POLICY_VIOLATION}` for permanent,
`UNKNOWN_SERVER_ERROR` fixed for temporary failures); `drop` on produce is
startup-rejected; the direction × policy matrix is validated in `initialize`, beside the
existing fail-fast checks. `SchemaRef` may exist (later) as *plugin* config for
schema-selection plugins — it is not in the filter config. The `transformations`/
`NamedTransformation` stubs and the commented-out code from the investigation are
**deleted**, not revived. Empty `steps` + no batch edit ⇒ verbatim passthrough (the
encoder does the whole-batch byte copy — zero decode cost for unmatched pipelines;
matters on fetch-heavy deployments).

### 3.5 RecordEdit algebra (L0 additions, phase P3)

```java
/** Composition of edits over the original record. Scalar last-writer-wins; header
 *  patches concatenate; a later REPLACE_ALL supersedes all earlier header state. */
RecordEdit andThen(RecordEdit after);

/** Resolve this edit's effect over the original — same resolution the encoder uses. */
ResolvedRecord resolve(RecordView original);
```

`ResolvedRecord` is what a signing stage sees after a masking stage: the masked value
bytes, already in hand — no re-serialization, no re-read of the source block. The pipeline
threads it (`StageInput.resolved()`). Parity between `resolve()` and the encoder is
asserted by test (the strongest invariant in the engine: *what a plugin observes is
byte-identical to what the proxy writes*).

## 4. Semantics pinned down

1. **Stage output** is `StepOutcome` only; `keep()` is the only identity; a null buffer
   means "clear the record member" (spelled `clearKey()/clearValue()` in the edit builder),
   never "keep"; drop is fetch-only and enforced at the pipeline boundary.
2. **Ordering**: config order significant and documented; header `REPLACE_ALL`
   supersedes; scalars last-writer-wins; pipeline cost O(stages × record).
3. **Threading**: as in §3.2. Plugins never block the dispatch thread; plugins must be
   thread-safe (shared instances, multiple event loops); the engine marshals completions
   onto the assembly executor.
4. **Errors** (`onError` terminal policy, always a map; direction-validated at startup):

   | policy | produce (IN) | fetch / share-fetch (OUT) |
   |---|---|---|
   | `fail` (default) | connection dropped; nothing forwarded | connection dropped; nothing partial |
   | `drop` | ✗ startup reject | record-granular excision (engine supports `drop()`) |
   | `respond` | **KIP-467** (below) | failed partition rewritten `records=null` + `errorCode` |
   | `passthrough` | raw record; WARN + metric; explicit, never default | same |

   - Produce-side `respond` = KIP-467 / RecordValidationFilter shape: the request is not
     forwarded; all partitions get `INVALID_RECORD`; each guilty partition additionally
     carries `recordErrors: [{batchIndex, batchIndexErrorMessage}]` naming the position
     of the offending record **within its batch** (0-based, wire order; the KIP-467 wire
     semantics — the broker validates with a positional zipWithIndex) plus a partition
     `errorMessage`. Temporary failures instead use `UNKNOWN_SERVER_ERROR` with **no**
     `recordErrors` (retriable, broker never saw the request). `recordErrors` requires
     produce v8+; absent silently on earlier versions.
   - Fetch-side `respond`: failed partitions rewritten in place (`records=null`,
     `errorCode` per failure category); sibling partitions deliver normally.
   - Validation is layered: self-contained rules in the `ErrorPolicy` compact
     constructor (whitelist, coherence); direction-dependent rules in
     `RecordManipulation.initialize` (drop × INTO_CLUSTER ⇒ reject, etc.).
5. **Resources**: one window slot per record across the pipeline (all stages), W is a hard
   cap after the issue-gate fix; decode-time caps reject bombs; the global byte budget
   (P9) layers on top — plugins never see any of it.
6. **Facts the config validator enforces at startup** (fail-fast): drop×produce
   rejection; `onError` direction matrix; every referenced plugin exists and
   instanceof-checks for its layer (`ApplyTo.via` ⇒ `PayloadTransformService`);
   `headersWithKey(<name>)` targets exact-match only; batch edits (compression/timestamp-shift)
   wire or are rejected — never silently ignored; no configuration is accepted and then
   dropped on the floor, ever.

## 5. Module map and build order

Group placeholder `io.recordmanipulation`; Java 17+; Maven; Apache-2.0 headers;
checkstyle + spotbugs aligned with kroxylicious conventions; CI (GitHub Actions)
building and testing on every push. `kroxylicious.version` is a single property pinning
all kroxylicious artifacts.

```
manipulation/                      parent pom (dependencyManagement, build, CI)
├── manipulation-records/          L0 engine: views, edits, encoder, driver, options
├── manipulation-spi/              L1 record-scope SPI + L2 payload-scope SPI:
│                                  RecordTransform/StepOutcome (spi.record), Payload,
│                                  PayloadCodec, CodecTag (spi.payload), sealed
│                                  TransformException hierarchy (spi.error)
├── manipulation-sdk/              SDK helpers (Framing, SchemaFingerprints) [phase P11+]
├── manipulation-budget/           InflightBudget: async byte-permit pool [P9]
├── manipulation-filter/           the Kroxylicious filter plugin (FilterFactory):
│                                  config, compiled manipulations, pipeline, ApplyTo bridge,
│                                  batch axis, onError plumbing, KIP-467 respond, metrics
├── manipulation-plugins/          small genuinely-useful L1 plugins:
│                                  InjectHeader, OnError (absorber decorator)
├── manipulation-format-json/      L2 JSON codec (Jackson 2) + JsonRemoveProperties (JSONPath)
│                                  + JsonApplyPatch (RFC 6902)
├── manipulation-test-plugins/     scripted/recording plugins for unit & integration tests
└── manipulation-it/               integration tests: real proxy + real Kafka cluster
```

Dependency direction (A ← B means B depends on A): the payload-scope package carried by
`manipulation-spi` references only our own types (`Subject`, and — since the header
unification — `manipulation.records.HeaderView`); `manipulation-records` depends only on the pinned kroxylicious artifacts;
`manipulation-spi` depends on `manipulation-records` (its own `kroxylicious-api` usage is
provided scope); `manipulation-filter` depends on `records` + `spi` + `budget`;
`manipulation-format-json` on `spi` only; `manipulation-plugins` on `spi`;
`manipulation-test-plugins` on `spi` (+ the `spi` test-jar for a test codec);
`manipulation-it` depends on all. No module depends on anything kroxylicious beyond the
pinned artifacts.

### Phases

Sizing: each phase targets roughly ≤ 800–1000 lines of production code plus tests, and
is independently reviewable and releasable-ish. Test expectations are part of the phase
definition; no phase merges red.

**P0 — Project skeleton.**
Parent pom (module list, `kroxylicious.version`, dependencyManagement, release plugin,
checkstyle/spotbugs/enforcer), license headers, `.gitignore`, CI workflow, README stub,
`CONTRIBUTING` note. No production code. *Tests*: none beyond the build itself.
Review: pom correctness only.

**P1 — L0 engine, part 1: read model & edits** (`manipulation-records`). *Landed* —
commit `5ebdd98`. Port `BatchView`/`BatchViewImpl`, `RecordView`/`RecordViewImpl`, `MemberEdits`,
`HeaderEdits` (with the ordered-op/duplicate-key semantics and all its unit tests),
`RecordEdit`, `BatchEdit`. javadoc honest about bounds; control-batch handling left for
P2. *Tests*: **no standalone `HeaderEdits`/edit-type test classes existed in the
investigation** (their semantics were exercised only through the encoder), so direct
unit tests were written against the edit model — `HeaderEdits.apply()` semantics incl.
ordered ops over duplicate keys and `WhenAbsent` fallbacks, `RecordEdit`/`MemberEdits`
resolution, `BatchEdit` modes and mutual exclusion, view framing metadata. The
encode/splice scaffolding tests for the non-compressed case were **deferred to P2**
(they require the encoder).

**P2 — L0 engine, part 2: frames, encoder, driver** (`manipulation-records`). *Landed* — commit `e87dc75`.
Port `RecordFrames`, `BatchEncoder` (pristine fast path, splice, header-only timestamp
shift, empty-batch retention, control batches verbatim, delete-horizon × timestamp
rejection), `AsyncTransformDriver`, `TransformOptions`, `RecordFrames.of` null/type
check, and the **issue-gate fix**; add **`BatchView.batchOrdinal()`** (0-based data-batch
index in partition iteration order). *Tests*: port `RecordFramesTest` and
`RecordFramesAsyncTest` in full (byte-identical passthrough, splice correctness,
control-batch verbatim, drop-on-fetch, async order despite scrambled completion,
window bound incl. one oversized batch, batch ordinal assignment); add the
**encode/splice scaffolding tests borrowed from `RecordFramesTest` for the non-compressed
case, deferred from P1**; property-style test
that `resolve()` output (P3) matches encoder output once P3 lands — held for P3.
Also fold in the legacy-format decision: the investigation's
`BatchEncoder.encode` copies `magic < V2` batches verbatim, which would silently discard
any edits computed for them — decide deliberately (fail closed with attribution when a
legacy batch carries a non-keep edit, or passthrough with metric + WARN) rather than
inherit the silent discard. *(Done: fail closed with attribution; the default is under
review — see issue #2.)* The javadoc audit and the worked package-info example (§3 principle 6)
are tracked in P14.

**P3 — Edit algebra** (`manipulation-records`). *Landed* — commit `5edc84f`.
`RecordEdit.andThen` (scalar last-writer-wins; header patch concat; later `REPLACE_ALL`
supersedes) and `RecordEdit.resolve(RecordView)` → `ResolvedRecord`; internal sharing
with `MemberEdits.resolve*` preferred over duplication. *Tests*: matrix tests for
`andThen` (empty/identity/supersede/concat/clear semantics); **parity tests: for every
compression × edit kind, `new BatchEncoder` writes exactly `resolve()` output** (the
load-bearing invariant); timestamp SET/SHIFT interplay. Also landed as part of the
phase: `ResolvedRecord` key/value are enforced read-only views (`asReadOnlyBuffer`);
`resolve()` on a drop throws `IllegalStateException`.

**P4 — L1 SPI module** (`manipulation-spi`). *Landed* — commit `396c5b4`.
Depends on `manipulation-records` (for `BatchView`/`RecordView`/`RecordEdit`/`ResolvedRecord`).
`RecordTransformService`, `RecordTransform`, `StageInput`,
`StepOutcome`/`StepEdit`/`StepFailure`, `TransformException` (sealed hierarchy —
`PermanentTransformException` / `TemporaryTransformException` non-sealed cases; unchecked; attribution strings), `TransformInitializationContext`
(`serviceClient`/`pluginInstance` — mirrors the kroxylicious interface plugins already
know), package-info contract docs (threading, thread-safety, lifecycle) that state the
client contract only, per §3 principle 6: what a plugin developer must know — plus explicit
must-not-assume clauses (e.g. exception types and wrapping are unspecified, and callers
must not rely on them); implementation detail stays in regular comments. package-info
carries a minimal worked example of the intended usage so the contract is discoverable
without prose. `ResolvedRecord`
stays in `manipulation-records` (it is the return type of `RecordEdit.resolve()`);
`manipulation-spi` imports it from there — no cycle. API-only: no
behaviour. Also landed as part of the phase: `TransformException` hierarchy sealed — exactly two non-sealed cases (`PermanentTransformException`/`TemporaryTransformException`), `Category` enum and factories gone; `StageInput.resolved()` throws
`IllegalStateException` unless the pending outcome is a non-drop `StepEdit` (mirrors
`RecordEdit.resolve()`); the sealed `StepOutcome` is documented as fixed for the lifetime
of an SPI major version; the `api-compat` japicmp profile is wired (activates on
`-Dapi.compat.reference.version=<released>`; only the API modules opt in). CI passes the
last released version from the first release onwards (P18). *Tests*: compile-level API tests (service loader wiring), javadoc lint;
`japicmp` baseline established from day one so accidental API breaks fail the build.

**P5 — L2 SPI module** (`manipulation-payload-spi`). *Landed* — commit `b74d72d`.
`Payload` (bytes + optional tree, memoized `bytes()`, `as(codec)`), `PayloadCodec` +
`CodecTag`, `PayloadContext` (lazy write), `PayloadTransform(Service)`, package-info
with the zero-marshalling rule, the never-retain/never-share-trees rule, and the
cross-format-unsupported rule. API-only. As with P4, the package-info docs state the
client contract only (§3 principle 6) and carry a minimal worked example. *Tests*: API
compile tests; a `PayloadCodec`
conformance-test kit in the module's test-jar (golden cases every format plugin must
pass: tag comparison, read/write round trip, tree-carry identity) — consumed by
`manipulation-format-json` and future format modules. Deviations from the sketch, both
deliberate: the payload-scope context is its own type, `PayloadInitializationContext`
(the module must stay self-contained — no dependency on `manipulation-spi`); and
`PayloadCodec.treeType()` is abstract rather than `default` (a default cannot know the
tree type, and the zero-marshalling rule needs one).

**P6 — Filter skeleton, selection and passthrough** (`manipulation-filter`). *Landed* — commit `ef062a4`.
Config records (`RecordManipulationConfig` with `onError` default + `manipulations` +
`services`; `When` with `Direction`/`TopicName`/`SubjectMatch`; `Then` with batch axis
(`compressionType`, `shiftTimestampBy`) and `steps:` list (empty allowed); `StepConfig`
(plugin + config)); `RecordManipulation` FilterFactory (plugin registration, fail-fast
validation: direction matrix skeleton, drop×produce rejection deferred to pipeline but
validated here where statically known); `RecordManipulationFilter` implementing
`ProduceRequestFilter`/`FetchResponseFilter`/`ShareFetchResponseFilter`; compiled
manipulation matchers (topic/subject/direction); **robustness carried from review**:
null-records fetch partitions short-circuit to passthrough (never NPE); KIP-951/KIP-516
name-resolution failures → match treated as false + metric + WARN (never NPE,
consistent across the three paths — fix the investigation's ShareFetch-only handling);
`topicMatcher` null-safe; batch axis **wired** via
`applyAsync(batchTransform, transform, out, options)`; empty steps + no batch edit ⇒
pristine copy; control batches untouched; `RecordManipulationFilter` constructs the
engine with an explicit `windowSize` from config (default 50), not a hardcoded value.
Metrics scaffolding (`manipulation.records`, `manipulation.errors` — see P8).
`shiftTimestampBy` uses the proxy's compact duration spelling (`5m`) and nothing
else — one duration format across the proxy's config; ISO-8601 input is rejected.
The executor is taken in `createFilter`, not
`initialize` (the initialize-time context carries no dispatch executor — the
investigation's call would have failed startup on a real proxy). Empty steps +
non-empty pipeline items are rejected at startup; the pipeline itself is P7.
*Tests* (with `kroxylicious-filter-test-support`'s `MockFilterContext`, not a vendor;
`manipulation-test-plugins` arrives in P7):
config bind, direction/topic/subject/predicate matching, passthrough byte-equality,
null-records fetch partition passthrough, name-mapping failure passthrough, unsupported
config rejected at startup, produce/fetch/share-fetch paths.

**P7 — Pipelines of stages** (`manipulation-filter`, `manipulation-spi`, `test-plugins`). *Landed* — commit `9e5e48f`.
`StageInputImpl` (resolved() rebuilt on edit change), pipeline construction (per-record,
config order, `StepFailure` propagation, drop-on-produce rejected at the pipeline boundary),
single window slot per record across stages, attribution (step index + plugin name), the
`ApplyTo` bridge L1 plugin (`recordMember: recordKey|recordValue|headersWithKey(<name>)`, `onAbsentMember: skip|fail|clear`,
`via:` instanceof-checked at startup, header exact-name only), `RecordEdit.value(...)`
sugar validated, `manipulation-test-plugins` arrives here (RecordingPlugin,
ScriptedFailurePlugin, LatencyPlugin). Failure ⇒ whole-partition fail-closed for now
(connection closed, attribution logged + metric); `onError` policies land in P8.
*Tests*: pipeline ordering, last-writer-wins, header concat, `REPLACE_ALL` supersede,
`StepFailure` attribution (index + name), one window slot across a 6-stage pipeline
(instrumented plugin asserting max concurrent stages per record == 1), `ApplyTo`
behaviours (onAbsentMember→skip/fail/clear, header exact name, one-level nesting enforced,
wrong-layer `via` plugin rejected at startup), drop-on-produce mid-pipeline rejection,
batch axis + record pipeline compose (recompress + mask in one pass).

**P8 — Error model end-to-end** (`manipulation-filter`, `manipulation-plugins`). *Landed* — commit `401d522`.
`onError` policies (`fail` default; `drop` fetch-only; `respond`; `passthrough`),
always-map YAML, direction validation at startup; `StepFailure` → policy application;
**KIP-467 produce `respond`**: request not forwarded, all partitions `INVALID_RECORD`,
guilty partitions carry `recordErrors` (the position of the offending record within its
batch + message, the KIP-467 wire semantics) — mirror
`kroxylicious-record-validation`'s approach via `shortCircuitResponse`; temporary
failures → `UNKNOWN_SERVER_ERROR`, no `recordErrors`; fetch/share-fetch `respond`:
failed partitions rewritten `records=null` + `errorCode`, siblings deliver; **`OnError`
L1 decorator plugin** (`on: permanent|any`, `substitute: {clearValue: true}` etc.) in
`manipulation-plugins`; `manipulation.errors{policy,category}` metric; WARN log per
manipulation on passthrough (never silent). *Tests*: full policy × direction matrix;
KIP-467 response asserted record-by-record in a produce harness (record position within
its batch correct for multi-batch partitions); temporary→`UNKNOWN_SERVER_ERROR`; absorber precedence
(downstream sees failure; first absorber wins; non-absorbed → terminal policy); fetch
partition rewrite leaves siblings intact; passthrough counted and logged. The
`StepFailure`/`TransformException` semantics documented in javadoc are the client
contract (§3 principle 6): attribution guarantees (step index + plugin name travel on
`StepFailure`), propagation/absorption precedence, and explicit must-not-assume clauses
(exception types and wrapping unspecified); internals stay in comments.

**P9 — Memory budget** (`manipulation-budget`, `manipulation-filter`, `manipulation-records`). *Landed* — commit `3106e83`.
`InflightBudget`: async byte-permit pool, CAS fast path limited to when no waiter is queued
(a newcomer never leapfrogs the FIFO; the non-atomic check-and-reserve is closed with a
double-check and a rollback hand-back), FIFO waiter queue, oversized-item
rule (admit an item only when the pool is genuinely idle), grants complete wherever
release happens (callers marshal onto the assembly executor), idempotent release;
no true-up in v1 (generous ratio, Layer B as the backstop). **Layer A**: filter
acquires a saturating per-batch estimate (compressed × compressionRatio, uncompressed
exact, × outputToInputSizeRatio) per message before work begins, releases in `whenComplete`
around the whole operation (including forwarding) — enforcing via the existing
`handleDeferredStage` autoRead pause = client throttle. Unmatched messages are never charged.
**Layer B**: caps at decode time enforced by a bounded decoder (`maxDecompressedBatchBytes`,
default 64 MiB; `maxRecordsPerBatch`, default 10,000). Each record's declared size is checked against
the remaining byte budget *before* any buffer proportional to it is allocated, so a decompression bomb —
up to one giant record with an attacker-controlled size varint — fails with `DecompressionLimitException`
before the bytes that would exhaust the heap are materialized; legacy compressed batches are pre-flighted
the same way. (An earlier "CountingLimitInputStream on `recordInputStream`" approach, and a streaming
count that catches the bomb only after per-record allocation, were both insufficient: upstream
`DefaultRecord.readFrom` allocates from the declared size *before* reading payload.)
Exceeding ⇒ the transform fails fast with
`DecompressionLimitException` (unattributable ⇒ `fail` semantics, even under `onError: passthrough`).
**Layer C**: deferred (issue-gate fix already landed in P2; engine-level acquisition in `openNext`
via `TransformOptions.budget` not implemented — it was marked stretch, may defer).
Config block `resourceControl: { inflightBudgetBytes, decompressedBatchLimitBytes,
maxRecordsPerBatch, compressionRatio, outputToInputSizeRatio }` — `perConnectionBudgetBytes`
is deliberately absent in 0.1.0 (unknown keys are rejected at binding; global FIFO only, nested
per-connection acquisition deferred). Sizes are compact binary sizes (`512Ki`, `128Mi`, `1Gi`) —
the proxy has no byte-size type. One process-wide instance, created by the filter factory.
Metrics (permits held, acquire waiters, wait time, releases): `manipulation.budget.permits_held`,
`manipulation.budget.waiters`, `manipulation.budget.acquire_wait` (timer), `manipulation.budget.releases`.
*Tests*: budget pool unit tests (contention, FIFO order, oversized item,
double-release, no starvation); decode-bomb test (hand-built snappy/zstd payload just
under/over the cap); fault-injection test with a 1-record budget and a slow plugin
asserting work serializes, nothing is dropped, budget is released on failure, and the
20s defer backstop still applies; allocation smoke (no unbounded retention across
100 sequential manipulations — measured).

**P10 — Useful plugin: header injection** (`manipulation-plugins`). *Landed* — commit `ab8a64e`.
`InjectHeader` (L1): `key`, `value` (static string, or `${epochMilli}`-style single
placeholder if wanted — keep minimal: static value only in v1), `whenAbsent`/`replace`
option via `HeaderEdits`. Demonstrates L1 + header pipeline interacting with record-axis
stages. *Tests*: inject/replace/first/last semantics, composition with a value-step in
one pipeline, ITs cover client-visible effect in P13.

**P11 — Useful plugins: JSON format** (`manipulation-format-json`). *Landed* — commit `9efefc8`.
Jackson-2-backed `PayloadCodec<JsonNode>` (+ `CodecTag("json", null)` — schemaless)
passed through the L2 SPI; **`JsonRemoveProperties`**: `remove: ["<json-path>", ...]`
(JSONPath, compiled once at configure), removes matching properties, no-op on miss,
clear error on non-JSON payload ("payload is not JSON"); tree-carry identity path
(no re-encode when nothing changed) — asserted via `PayloadCodec` conformance kit +
zero-marshal counter. *Tests*: nested removal, property removal inside arrays, missing path,
type-mismatched path, invalid JSON error message, identity no-op keeps bytes (splice
preserved), conformance kit passes, big-doc sanity.

Decisions made landing the phase:
- Jackson 2, as sketched (§7) — the proxy classpath already carries Jackson 2.22.3
  and a second major Jackson line is not justified while the conformance kit shows
  tree identity parity with Jackson 2.
- JSONPath via `com.jayway.jsonpath:json-path` 2.9.0 (new third-party dependency;
  `JacksonJsonNodeJsonProvider` works directly on `JsonNode` trees). It needs
  `slf4j-api` (already provided by the proxy) and, transitively, `json-smart`.
- "No-op on miss" is implemented with `Option.SUPPRESS_EXCEPTIONS`: a path that
  matches nothing — absent property at any depth, or a path segment whose shape does
  not fit the document (e.g. `$.card.cvv` with `card` a string) — is a no-op, so a
  mismatch is never an error. A record fails only when the payload cannot be parsed
  as JSON (or evaluation itself raises, e.g. a throwing filter expression); those
  failures still fail the partition under the configured `onError` policy. If
  fail-closed on shape mismatch is ever wanted instead, the change is one line
  (options) plus javadoc and one test.
- Change detection is `deepCopy` + `JsonNode.equals` rather than in-place edits, so a
  carried tree is never mutated in place (contract: trees may be retained elsewhere)
  and "no change" is reference-identical `member` (splice preserved).
- Paths must start with `$` (rejected at startup otherwise); matched array indices /
  wildcards delete the element, shrinking the array.
- Verified end-to-end through the real proxy machinery as a scratch check (produce
  path, `ApplyTo` → `JsonRemoveProperties`, cvv removed, non-JSON record fails the
  partition), then reverted; the durable client-visible proof is P13.

**P12 — `JsonApplyPatch`** (`manipulation-format-json`). *Landed* — commit `50e72cd`.
RFC 6902 JSON Patch; same plugin shape as JsonRemoveProperties.
Decisions made landing the phase:
- The plan's "`jackson-jsonpatch`" does not exist on Maven Central. The plugin uses
  `com.flipkart.zjsonpatch:zjsonpatch:0.4.16` (Apache-2.0). `JsonPatch.apply(patch, source)`
  is called patch-first (zjsonpatch's argument order) and returns a copy of the document,
  so a carried (shared, mutable) tree is never modified in place. The library's strict
  RFC 6902 default mode is used (`CompatibilityFlags.defaults()` is empty).
- Configure-time fail-fast is layered: our own per-operation checks run first (array of
  operation objects; `op` one of `add`/`remove`/`replace`/`move`/`copy`/`test`; RFC 6901
  JSON Pointer syntax for `path`/`from`, including `~0`/`~1` escapes; `value` required — but
  may be JSON null — for `add`/`replace`/`test`; `from` required for `move`/`copy`; failures
  name the operation's index), then `JsonPatch.validate` runs as a backstop. The backstop is
  required because zjsonpatch leaks a raw `StringIndexOutOfBoundsException` for a bare
  trailing `~` in a pointer; our checks reject that first with a legible message.
- The patch is configured YAML-native — a list of operation objects bound as `JsonNode` —
  not JSON embedded in a string, so there is no JSON-in-YAML escaping. Verified to bind
  through the proxy's Jackson-YAML config binding (`ConfigParser` uses a YAML `ObjectMapper`
  with `readValue(String, Class)`); the patch is deep-copied at bind time so the configured
  transform holds a private snapshot.
- Runtime failure semantics: a `test` operation whose value does not match, an unresolvable
  pointer (missing member, array index out of bounds, adding through a missing parent) or any
  other application failure fails the step with a message starting `payload could not be
  patched` (operation, pointer and reason included, via the library's exception rendering);
  the record then fails under the configured `onError` policy. Removing a member that does
  not exist is a no-op, not an error. RFC 6902 `replace` is strict: the target member must
  exist. Additional operation members are ignored, as RFC 6902 specifies.
- A net-zero patch (e.g. `replace` with the value already present) leaves the payload
  reference-identical, preserving the splice fast path, exactly like JsonRemoveProperties'
  no-op detection.

**P13 — Integration tests** (`manipulation-it`). *Landed* — commit `6c2022c`.
`io.kroxylicious.testing:testing-junit5-extension` (annotation-driven cluster provisioning,
single-broker in-VM KRaft by default, no docker) + `kroxylicious-integration-test-support`
(the in-process proxy harness: `KroxyliciousTester`, `KroxyliciousConfigUtils.proxy(...)`,
`NamedFilterDefinitionBuilder`, all version-aligned to `kroxylicious.version`) +
`org.apache.kafka:kafka_2.13` declared test-scoped (its BOM marks it `provided`, so it must
be brought explicitly) — JUnit 5, `failsafe` bound to `verify`, so `mvn -B -ntp verify` in CI
runs them; there is no docker dependency anywhere. Scenarios (each a class):
`InjectHeaderIT` (produce→consume header seen by consumer; produce-path pipeline with a
value step composes), `JsonMaskIT` (produce CREDIT_CARD value masked to zeroes,
verified by consuming), `FailClosedIT` (stage fails → connection closed / or KIP-467
`respond` surface seen client-side with correct `recordErrors`), `FetchSideIT`
(fetch-direction `drop`/`passthrough`), `RecompressionIT` (snappy in → zstd out, broker
accepts, consumer decodes), `BudgetThrottleIT` (tiny `inflightBudgetBytes` + slow scripted
plugin ⇒ produce latency inflated, none failed, proxy alive), `OrderingIT` (multiple
partitions, no interleaving corruption). *Tests*: the ITs themselves; they run as part of
`mvn verify` (the failsafe `integration-test`/`verify` goals), which is the CI gate.

Decisions made landing the phase:
- The proxy IT harness is `kroxylicious-integration-test-support`, not something in this
  repo or the junit5 extension — `KroxyliciousTester` et al. ship there (it is in the
  kroxylicious BOM; pinned to `kroxylicious.version` via dependencyManagement), and our
  plugin jars reach the in-process proxy simply by being on the test classpath. The
  annotation-driven API used by kroxylicious's own ITs — `@ExtendWith(KafkaClusterExtension.class)`,
  `KafkaCluster`/`Topic` parameter injection, `@TopicPartitions(n)` — provisions the
  in-VM KRaft cluster per test method.
- `kafka_2.13` is `provided` scope in the testing BOM, so it is declared explicitly in
  `manipulation-it` (test scope, version `kafka-broker.version` aligned to testing 0.16.0's
  kafka.version property). Without it every IT errors with
  `ParameterResolution ... kafka/server/KafkaConfig`.
- Wire-level KIP-467 `recordErrors` (offending record's position within its batch,
  multi-batch) stays pinned by the unit tests (`RecordManipulationFilterErrorTest`); the
  ITs assert the client-visible surface instead — `INVALID_RECORD` surfaces as
  `InvalidRecordException` (temporary failures as `UnknownServerException`), and nothing
  is consumable afterwards. `recordErrors` are not exposed by the Java client.
- `BudgetThrottleIT`: an oversized reservation (2 KB record against a 1 KiB budget with
  `compressionRatio`/`outputToInputSizeRatio` = 1.0) is admitted only when the pool is
  idle, so the second produce — a *different* manipulation on a different topic, matched
  but without the gate — provably reaches the filter and is detained until the gated
  record is released. Asserted with `LatencyPlugin` gates and a bounded
  `futureB.get(2, SECONDS)` → `TimeoutException`, no sleeps. `LatencyPlugin` gates must
  be released on every path (a `finally` releases the id, idempotently).
- The empty-topic consume assertions poll for a bounded 3 s (`consumeExpectingEmpty`)
  instead of 10 s — an empty topic yields nothing until poll times out, so the long poll
  added ~30 s to the FailClosedIT for no signal.
- `EchoPayload`/`UpperCasePayload` (empty-config payload plugins) accept a null
  configuration, matching what the `via.config:` binding actually delivers when the key
  is absent; the `Via.config` javadoc now states that absent means the plugin is
  configured with null and a plugin that takes no configuration accepts that. (This was
  found by the ITs, not by review — the first `via: { plugin: UpperCasePayload }` run
  failed startup with `NullPointerException: config must not be null`.)
- `maven-failsafe-plugin` needs explicit `integration-test`/`verify` executions — the
  jar packaging binds nothing by default, and without them `mvn verify` was green while
  running zero ITs. The ITs are the CI gate, not a separate job; they add ~30 s and
  need no docker.
- ITs resolve sibling modules from the reactor (`-pl manipulation-it -am verify`, as CI
  does), never from a stale `~/.m2` — the installed 0.1.0-SNAPSHOTs can lag the working
  tree (observed: services file missing `InjectHeader`, startup NPE-style confusion).

**P14 — Javadoc audit.** *Landed* — commit `012b30c`. Audit `manipulation-records`, `manipulation-spi` and
`manipulation-payload-spi` against §3 principle 6 (client contract only): every public
type and member documented for its caller; must-not-assume clauses where useful (e.g.
exception types and wrapping unspecified; buffer validity windows; the tree-retention
rule; the drop rule); no internal detail; no plan references; examples stay minimal and
contract-relevant, not tutorials. Fix violations in place; the three modules' javadoc is
warning-clean. Other modules' javadoc is out of scope for the audit (written to the same
standard; spot-fix only if a violation surfaces in passing).

Decisions made landing the phase:
- No plan references or layer shorthand existed anywhere — the P1–P13 javadoc was written
  to the standard; the fixes were small and surgical. The one outright
  error found: `BatchView.batchOrdinal()` was documented as the KIP-467 `recordErrors`
  `batchIndex` — it is not (that names a record's position within its batch); reworded to
  diagnostics-only with a must-not-assume clause.
- `TransformInitializationContext` gained the unknown-name/unspecified-exception clause its
  payload-scope counterpart already carried.
- Driver-behaviour promises a caller must not rely on were dropped (warm-stage "no window
  slot"); only the inline/no-thread-hop guarantee remains.
- `AsyncTransformDriver.marshal()`'s `toCompletableFuture()` is P15's code change, not an
  audit fix; the audit deliberately changed no behaviour.

**P15 — AsyncTransformDriver: completion-stage independence.** *Landed* — commit `0716516`. `marshal()` calls
`toCompletableFuture()`, which may throw `UnsupportedOperationException` per the JDK
contract (a `CompletionStage` need not be future-backed). Adopt foreign stages gracefully — probe
`isDone()` without `toCompletableFuture()`; only the already-complete fast path may assume more — and
never document the limitation as contract. *Tests*: a driver stage backed by a hand-rolled `CompletionStage`
whose `toCompletableFuture()` throws `UOE` flows through the driver (completion observed, ordering
preserved, no exception); existing async tests stay green.

Decisions made landing the phase:
- `CompletionStage` declares no `isDone()` (it is a `Future` method), so the "probe `isDone()`
  without `toCompletableFuture()`" wording is implemented with a non-async `whenComplete`
  side-effect probe, which runs inline for an already-complete stage. A foreign stage
  that defers even non-async completion actions takes the hop path instead — always correct,
  no assumption beyond the interface. `marshal()` never calls `toCompletableFuture()` at
  all; the not-done path hops via `whenCompleteAsync`, which is correct however complete the
  stage is when the hop is attached.
- The test double is `UnbackedFuture` — a `CompletableFuture` subclass overriding
  `toCompletableFuture()` to throw UOE (the method is not final). `ControllableTransform`
  gained a `foreign` mode; the three new tests cover ordering under scrambled completion,
  the already-complete fast path, and exceptional completion through the hop.

**P16 — Proxy User reference** (`docs/proxy-user-reference.adoc`, asciidoc). *Landed* — commit `3fad057`. Full config
schema incl. `resourceControl` and the `onError` table; the direction × policy matrix;
fail-closed semantics; budget sizing guidance (what to set, how to observe the budget
metrics, when to raise or lower); linked from the README.

Decisions made landing the phase:
- The page is standalone prose: no plan references, no layer shorthand — Proxy User-facing
  terminology only (record-scope/payload-scope steps as configured in `steps:`/`via:`).
- Installing section covers the jar set and the unshaded third-party deps the JSON plugins
  need (`json-path`, `zjsonpatch` and transitives), and the `kroxylicious.version` pin an
  Proxy User must match against their deployment.
- The `manipulation.errors` counter's real semantics are documented precisely: once per
  record absorbed by the terminal policy (`passthrough`/`drop`), once per failed partition
  under `fail`/`respond`; `OnError`-absorbed failures are not counted (only the terminal
  policy is), and a failure unattributable to a step (decode-cap trip, engine failure)
  always fails the message regardless of policy.
- Sizing guidance is anchored to the mechanism: `permits_held`/`waiters`/`acquire_wait` and
  the ~20 s deferred-stage backstop; the oversized-item rule (admitted only on an idle
  pool, never rejected) is documented as behaviour, not as a tuning knob.
- Client-visible `respond` behaviour documented the way the ITs assert it:
  `InvalidRecordException` / `UnknownServerException`; `recordErrors` not exposed by Java
  clients.
- No asciidoc toolchain exists in the build; the page is validated structurally by hand
  (balanced blocks, anchors resolve) until the docs get a toolchain.

**P17 — Plugin-developer guide** (`docs/plugin-developer-guide.adoc`, asciidoc). *Landed* — commit `5ac3e82`. The P4/P5
package-info contracts made prose: record-scope and payload-scope concepts,
lifecycle, threading, error semantics and the zero-marshalling rule; a minimal worked record-scope
example and a minimal worked payload-scope example (both compiled against the build before landing);
the normative contract stays the package-info javadoc — the guide points at it, it does not restate or fork it.

Decisions made landing the phase:
- Both worked examples were compiled against `target/classes`; that compile caught a real compile error in
  the payload-scope package-info javadoc's example (lambda parameter `context` shadowed the `configure`
  method parameter — a compile-time error). Fixed in the same phase; javadoc examples should be compiled
  when touched, not just eyeballed.
- The guide points at the package-info javadoc as the normative contract throughout; summaries are kept
  shallow deliberately so the contract does not fork. No plan references, no layer shorthand; Proxy User-facing
  terminology only.
- Covers both scopes (record-scope, payload-scope), the cross-scope bridge (`ApplyTo`), lifecycle, threading,
  outcomes/pipeline, error semantics, configuration binding (strict binder, absent `config:` ⇒ null), plugin-name
  resolution, packaging (services file ⇒ silent undiscovered-plugin failure mode), testing (incl. the
  `PayloadCodecConformanceTest` kit) and stability expectations — additive-only within an SPI major, nothing
  stable until the first release.
- No asciidoc toolchain exists in the build; the page is validated structurally by hand until the docs get
  a toolchain.

**P18 — SPI compatibility policy + japicmp in CI** (`docs/spi-compatibility.adoc`,
asciidoc). *Landed* — commit `7e1886c`. Semver policy for the API modules (`manipulation-records`,
`manipulation-spi`, the latter covering the record- and payload-scope packages): frozen from the freezing release except additive;
`japicmp` gates in CI against the last released version; what counts as additive; how a
release bumps the pin. CI wiring: a job resolves the last released version (git tag; else a
published GitHub release, resolving the version from Maven Central; no Central call at all
when neither exists) and passes `-Dapi.compat.reference.version=…`; a no-op while no release
exists; mandatory from the freezing release onwards.

Decisions made landing the phase:
- The baseline is resolved dynamically, never pinned in the pom (as the phase always implied):
  the `api-compat-reference` CI job runs `etc/resolve-api-compat-reference-version.sh`
  (strict-semver git tag, optional leading `v`, pre-releases ignored; else the GitHub
  Releases API — no published, non-draft release means the gate is inert and Maven Central is
  never consulted (so CI is green before the first release even if Central rate-limits); only
  if a published release exists is the version resolved from the published Maven metadata for
  `manipulation-spi` on Central). There is no pin
  to bump — cutting the freezing release (tag + publish) activates the gate for the next CI run by itself.
  Resolution failure once any release exists is fatal by design ("mandatory from the freezing release
  onwards"), not a silent skip; only complete absence of a release yields a gate-free build.
  `fetch-depth: 0` in the job is load-bearing (tags are not fetched by default).
- The pre-existing `breakBuildBasedOnSemanticVersioningForMajorVersionZero=true` was dead
  config — japicmp's change-level analysis is gated on `breakBuildBasedOnSemanticVersioning`,
  which was never set. The base flag is now set too, so the 0.x line gets the post-1.0
  change-level analysis. The binary-incompatible veto remains unconditional. Verified green
  against a synthetic local-only identical `0.0.0-baseline` (installed, checked, then removed).
- The doc covers what the gate cannot see (semantic/contract changes — review-enforced),
  what counts as additive (incl. the sealed-`StepOutcome` exemption, the enum-constant
  caveat, and the abstract-method-on-implemented-interface rule), running the gate locally
  (never with the project's own version), and the deliberate breaking-on-purpose path
  (major bump; the binary veto is relaxed only by an explicit reviewed profile change or a
  justified `-Djapicmp.skip=true` on the release build).
- Also fixed in `a93cde3` (the phase commit depends on it): the mycila license check —
  part of `verify` — had been red on `main` since P16 (asciidoc header blocks need a blank
  line after the closing `////`; the new shell script needed a standalone leading comment
  block). All 8 license-checked files pass; full `mvn verify` is green including the ITs.
- `docs/spi-compatibility.adoc` is linked from the README; asciidoc validated structurally
  by hand (balanced blocks, anchors resolve) as in P16/P17. No plan references; terminology
  consistent with the other pages.

**P19 — Dependency-upgrade playbook** (`docs/upgrading-kroxylicious.adoc`, asciidoc). *Landed* — commit `075bf61`.
How to bump `kroxylicious.version`: the single-property change; what drifts (the internal
record model and generated message classes — where the binding lives, and why
`manipulation-records` is the blast radius); testing-artifact alignment incl.
`kafka-broker.version`; japicmp baseline expectations; the gate (full `mvn verify` incl.
the ITs). The Kafka client version matrix for ITs (e.g. last two supported lines) is a
decision to take at release time, not here — recorded as deferred.

Decisions made landing the phase:
- Every factual claim in the page was verified against the local `~/.m2` artifacts and the
  build files, not written from memory: `kroxylicious-api` 0.25.1 carries ~740 classes under
  `io/kroxylicious/kafka/common` (the vendored fork, built from Apache Kafka tag 4.3.0);
  `kroxylicious-bom` manages every Kroxylicious artifact this project consumes except
  `testing-junit5-extension` (separate `testing-parent` release train, pinned by
  `kroxylicious.testing.version`); `testing-parent` 0.16.0 builds against `kafka.version`
  4.3.1 (hence `kafka-broker.version` 4.3.1) with awaitility 4.3.0 and log4j 2.26.1 — all
  three alignment comments in the parent pom are true as written.
- The one uncomfortable fact the page had to state plainly: this project's published API
  exposes Kroxylicious types in public signatures — `BatchView.compression()` returns the
  internal `CompressionType`, `RecordView.headers()`/`ResolvedRecord` expose `Header`,
  `RecordFrames.of(BaseRecords)` is public, `configure` throws `PluginConfigurationException`.
  Hence: an upstream rename/removal surfaces as compile failure in `manipulation-records`
  or `manipulation-spi` first (the early signal), and only reaches the japicmp gate if the
  repair changes a covered-module public signature — in which case the gate fails by design
  and the resolution is the breaking-on-purpose path in the SPI compatibility policy, never
  `-Djapicmp.skip`. The pin itself never moves the japicmp baseline.
- The upgrade procedure explicitly forbids reflecting/casts around Kroxylicious drift and
  keeps the bump to one commit (pin + any third-party pins + testing-rail alignment together),
  with the ITs-from-the-reactor rule (`-pl manipulation-it -am`, never `~/.m2`).
- README and the proxy-user-reference installing section now link the page; the proxy-user-reference
  link is phrased for maintainers building from source (it is not deployment guidance).
- As with P16–P18: no asciidoc toolchain — validated structurally by hand (anchors all resolve,
  `|===`/`----` balanced, empty line after the closing `////` per the license-check rule);
  no plan references; terminology consistent with the other pages. Full `mvn verify` green
  incl. the ITs.

**Deferred — release of 0.1.0 (not planned).** Split out of the former P14 and dropped
from the active plan (Tom, 2026-12-10); recorded so nothing is lost: changelog, release
checklist, fresh-clone verification, mandatory japicmp from the freezing release in CI, docs publication,
optional JMH benchmarks module (`manipulation-benchmarks`, scoped to splice vs re-encode),
the Kafka version matrix for ITs. None of this is prepared now; the freezing release is cut when
explicitly wanted.

### Phase dependency graph

```
P0 → P1 → P2 → P3 ─┬→ P4 ─→ P6 → P7 → P8 → P9 ─┬→ P13 → P14 ─┬→ P15
                   └→ P5 ─────────────┘        ├→ P10 ─┘      ├→ P16 → P17
                                               ├→ P11 ─┘      ├→ P18
                                               └→ P12         └→ P19
```

P1–P3 are the port (mechanical but review-heavy: byte-exactness). P6–P8 are where the
design risk concentrates (pipeline semantics, KIP-467). P9 is self-contained. P10–P12 are
small. P13 validates everything against reality. P14–P19 are the documentation and
hardening tail; P15 is the only code change in it. The release of 0.1.0 is deferred (see
above).

## 6. Testing strategy (cross-cutting)

- **Byte-exactness** (P1–P3): pristine copy reproduces input bytes; splice of unedited
  records; header-only timestamp rewrite; control batches verbatim; empty-batch
  retention; all four compression codecs × {keep, value-edit, drop, batch-edit}.
- **Parity invariant** (P3): `RecordEdit.resolve()` ≡ encoder output, per codec × edit.
- **Fault injection** (P8/P9): scripted failure/latency plugins; no wall-clock sleeps —
  latches and bounded `await`; budget behavior asserted, never timed loosely.
- **Contract tests**: `manipulation-test-plugins` (RecordingPlugin capturing every
  `StageInput`, ScriptedFailurePlugin, LatencyPlugin) shared by unit tests and ITs.
- **API stability**: `japicmp` on `manipulation-spi` / `manipulation-records` from the freezing release;
  additive-only between minors.
- **Coverage**: engine ≥ 90% line/branch (it's the correctness core); SPI modules
  compile+lint only; filter ≥ 85%; `manipulation-it` covers the main flows end-to-end,
  not permutations.
- **ITs against real broker+proxy** from P13; the same scenarios double as the release
  gate. The Kafka version matrix (e.g. last two supported clients) is a release-time concern (deferred with the 0.1.0 release; see P19).
- **Golden files** for KIP-467 responses (produce v9 flexible encoding) to lock wire
  compatibility.

## 7. Risks, open items, honest costs

- **Event-loop exposure**: synchronous CPU (JSON parse of a large value) runs on the
  filter-dispatch thread. Mitigations today: document non-blocking contract; bounded
  worker pool offload for `ApplyTo` payloads is a deferred-evaluation item (not in the active phases) (feasible:
  payload work is pure), but do not add it until measured.
- **SPI permanence**: once external plugins exist, both SPIs are public API forever.
  Mitigation: P4/P5 freeze + `japicmp` + additive-only evolution; `TransformException`
  semantics and `StepOutcome` are published knowingly.
- **Internal kroxylicious record model**: upstream could change `io.kroxylicious...internal`
  without notice; pin + CI against the deployment version; adapter concentrated in
  `manipulation-records` so the blast radius is one module.
- **Encoding edge cases inherited from the port**: delete-horizon batches × timestamp
  edits fail the transform (fail-closed) — documented, acceptable; carry the unit test.
- **Zero-marshalling is probabilistic**, never a correctness property; family-mismatch
  lint + `payload.transcodes` metric make it observable. Cross-codec-family pipelines
  degrade gracefully to bytes-SPI cost.
- **Throughput vs ordering**: in-order emission is mandatory; a slow record
  head-of-line blocks its batch and everything after it on that connection. Accepted
  (Kafka ordering semantics); bounded by the budget.
- **Jackson 2 vs 3** for `manipulation-format-json`: decided in P11 — Jackson 2,
  for interop with the rest of the JVM Kafka ecosystem and because the proxy classpath
  already carries Jackson 2.22.3. Jackson 3 possible later behind the same codec id;
  the conformance kit is the guard for any swap.
- **L2 SPI publication timing**: L2 ships with the first format plugin (P11), not
  before — avoids publishing an unvalidated seam. (The "publish L2 only after a second
  format exists" note from `../kroxy-dm/plan-spi-layers.md` is adapted: here the first format
  plugin exists in-repo at P11, which is sufficient to validate the seam; Avro comes
  next and will be the second.)
- **Shared budget service**: `manipulation-budget` is filter-scoped for now; if other
  filters adopt it, promote to a proxy-scoped shared service via a well-known
  `serviceClient("proxy.inflight-budget")` name (or plumb on `FilterFactoryContext` if
  upstream cooperates later).
- **Deliberately deferred**: `Pipeline` named templates; `header-matches()`;
  `transformTimeout` (20s deferral backstop stands); `throttle_time_ms` politeness on
  produce responses; cross-format mapping plugins; share-fetch ITs.
- **Double documentation**: this file supersedes `../kroxy-dm/plan-spi.md`, `../kroxy-dm/plan-spi-layers.md`
  and `../kroxy-dm/plan-allocation.md` — they are kept for history and marked superseded; do not
  edit them to track implementation drift.

## 8. Where everything went (source-document map)

From **`../kroxy-dm/plan-spi.md`**: `RecordEdit.andThen` + `ResolvedRecord` (§3.5/P3); window
issues (issue-gate fix P2; `TransformOptions` javadoc P2); drop-direction rule
(§4.1, P6/P7); pristine passthrough guarantee (§3.4, P6); "what gets deleted" list
(§3.1 P2, §3.4, §9 below); pipeline shape incl. per-record window accounting (§3.2, P7);
honest costs (§7). Its `BufferTransform` deprecation note is answered by deleting the
family outright (P4/P6).

From **`../kroxy-dm/plan-spi-layers.md`** (design baseline): two-layer SPI and the asymmetric seam
(§3); `StepOutcome` union + `StepFailure` + decorators (§3.2/§4.4, P4/P7/P8); error
model incl. KIP-467 produce `respond`, fetch-side partition rewrite, validation
layering, always-map `onError` (§4.4, P8); `ApplyTo` bridge and one-level nesting (§3.3,
P7); L2 zero-marshalling rule, `Payload`/`CodecTag`, lazy write, never-retain rule,
cross-format loud failure, byte-stage rule (§3.3, P5/P11); codec-uniformity lint (P7/P11);
SDK helpers (Framing, SchemaFingerprints — `manipulation-sdk`, P11+ as needs arise);
config shape with `onError` default/override (§3.4, P6/P8); deletion list (§9);
honest costs & open items (§7). Its "published only after a second format" deferral is
adapted (§7). Note: layers plan's engine references now point at `manipulation-records`.

From **`../kroxy-dm/plan-allocation.md`**: the whole of P9 (`InflightBudget`, Layers A/B/C,
threading rules, failure-semantics table encoded in §4/P8/P9, config block,
metrics, oversized-item rule, FIFO no-starvation, idempotent release
acquire-around-the-whole-operation Gotcha #1, accounting completeness Gotcha #2).
Engine-level Layer C is marked stretch; the issue-gate fix stays mandatory (P2).

From the **architecture review** (record-manipulation review): fetch/share-fetch
`records == null` NPE → passthrough short-circuit (P6); topic-id mapping failure NPE
(produce/fetch inconsistent with share-fetch) → uniform skip+metric (P6); batch edits
compiled-but-dropped (`compressionType`, `shiftTimestampBy`) → wired, never silently
ignored (§4.6, P6); `RecordFrames.of` blind cast → checked (P2/P6); sync/async API
duplication → single async SPI (P2/P4); parallel Buffer/Timestamp/Headers SPI families
→ single L1 (P4/P6); window/W honesty (P2/P9); decompression bomb + double decompression
(P9); no global accounting + no throttle hook → P9; `HeaderPredicate`/config validation
gaps + `transformations` required-but-unused + `NamedTransformation` stub + `SchemaRef`/
`SchemaRegistry` stubs + commented-out `createTransformations` → deleted (P6);
`first-match-wins` undocumented ordering → replaced by ordered pipeline (P7); no metrics →
`manipulation.records`/`manipulation.errors`/budget metrics (P6/P8/P9); wrong-config-field
error message in `compileHeaderPredicate`, `DependencyKey`/`DependenciesImpl` NPEs,
`CachingEntityResolver.UNBOUNDED`, unused `requireNoDependencies`, eager full-batch
materialization on the dispatch thread → either fixed in port (P2) or deleted with the
resolved-entities subsystem (P4/P6); event-loop CPU exposure → §7; KIP-467 precedent
(`kroxylicious-record-validation`) reused (P8).

## 9. Deleted from the investigation (not carried forward)

`BufferTransform(Service)`, `TimestampTransform(Service)`, `HeadersTransform` and their
module's `META-INF/services` entries; the resolved-entities subsystem (`Facet`,
`EntityResolver`, `CachingEntityResolver`, `LookupKeyExtractor`, `ResolvedEntities`,
`Dependencies`, `DependencyKey`, `DependenciesImpl`); `requireNoDependencies`;
sync `RecordTransform` and sync `RecordFrames.apply*` terminals; filter config
`transformations`, `NamedTransformation`, `SchemaRef`/`SchemaRegistry` (as *filter*
config; may return as plugin config later); `RecordManipulationConfig`'s stale javadoc
and the three mutually inconsistent documentation drafts; the `manipulation`-module
codecs wiring (`JsonRead`/`AvroRead`/`ProtoRead` etc. — superseded by the L2 codec
seam); `RecordValueTransform`/`RecordKeyTransform`/`*TimestampTransform` demo services
(replaced by real plugins in P10–P11); the hardcoded `windowSize(50)` (now config).

## 10. Definition of done

0.1.0 is releasable when: all phases P0–P19 are merged; the four useful plugins
(`OnError` from P8, `InjectHeader` from P10, `JsonRemoveProperties` from P11, and
`JsonApplyPatch` from P12) pass ITs against a real cluster; the budget fault-injection
test demonstrates throttling rather than failure; the documentation (P16–P19) is
published; `japicmp` gates the SPIs from the first release onwards (P18); and a release
of 0.1.0 is explicitly wanted — cutting it (changelog, fresh-clone verification, tag,
publish) is deferred and deliberately not part of the active phases.
