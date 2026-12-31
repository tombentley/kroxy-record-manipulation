# manipulation-filter

The Kroxylicious filter plugin itself: intercepts produce requests and fetch/share-fetch responses, selects which
partitions each manipulation applies to, runs the record-axis pipeline and the wire engine, and owns selection, the
block-scoped error policy, the inflight budget, services and metrics.

## What this module does

`RecordManipulation` is a Kroxylicious `FilterFactory` plugin. At startup it parses the YAML configuration
(`manipulations`, `services`, `resourceControl`, `onError`, `windowSize`), compiles each manipulation into an
immutable `CompiledManipulation`, creates the named services, resolves every configured step by implementation name
through the proxy's plugin framework (the general-purpose built-ins — `ApplyTo`, the presence gates, `Chain` —
live in `manipulation-steps` under the plugin aggregator), and wires their close order (steps, then services,
reverse creation order).
At run time it intercepts produce requests (`INTO_CLUSTER`) and fetch/share-fetch responses (`OUT_OF_CLUSTER`),
resolves topic ids to names where needed, applies **all** matching manipulations in order (batch edits compose
last-writer-wins per axis; step lists concatenate into one pipeline, one implicit failure block per manipulation),
transforms records through the wire engine, and writes back / forwards per the failing manipulation's `onError`
policy. The engine itself — the decode/apply/re-encode machinery in `manipulation.filter.engine` — is this
module's, ported from the Kroxylicious investigation and host-only; the views and the edit model it operates on
live in `manipulation-core`.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. The
Proxy User-facing identifier is the Kroxylicious plugin type name (`RecordManipulation`) — Proxy Users reference it
by implementation name in the proxy configuration, so renaming the class is a compatibility break.
`ConfiguredStep` is public by design (it is part of the compiled manipulation); everything in `...filter.config`
is the Proxy User-facing config model as records — binding rules are the proxy's strict parser, cross-field
validation happens at startup. The `manipulation.filter.engine` package is host-only wire machinery (the engine
moves bytes between Kafka's record model and the edit model in `manipulation-core`); it reads the covered edit
model and its `core.internal` helpers, and is not a plugin surface. The `ApplyTo` bridge plugin and
`RecordMemberTarget` live in `manipulation-steps`.

Javadoc is the contract for the handful of public types (`RecordManipulation`, `Init`, `ConfiguredStep`); the pipeline and
the wiring are internal and carry comments, not API commitments.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-CFG-01 | Intercepts only produce requests and fetch/share-fetch responses; `manipulations` required; `onError` (filter-wide default `fail`); `windowSize` default 50, ≥ 1; `services`; `resourceControl`. | `RecordManipulationFilter`, `RecordManipulationConfig`; `RecordManipulationTest` |
| FR-CFG-02 | Manipulation selects by `direction`, optional `inTopic` (exactly one of `withName`/`withNameIn`/`withNameMatching`), optional `clientSubject.containsPrincipal` (`withType` + one name criterion); anonymous clients never match a principal criterion. | `When`, `TopicName`, `PrincipalMatch`, `SubjectMatch`; `principalMatcherIsTypeSensitive` |
| UC-8 | Manipulations apply only to records from selected principals (e.g. only `app-*` producers), matched type-sensitively. | Owned via FR-CFG-02 above |
| FR-CFG-03 | An unresolvable topic id leaves that topic untouched and counts `manipulation.name_mapping_failures{virtual_cluster,direction}`. | `RecordManipulationFilter` |
| FR-CFG-04 | All matching manipulations apply in order: batch edits last-writer-wins per axis; steps concatenate into one pipeline, one implicit block per manipulation. | `RecordManipulationFilter#batchTransformFor`, `#blocksOf` |
| FR-CFG-05 | Startup fails on unknown keys (the proxy's strict parser rejects them), `drop` with `INTO_CLUSTER`, sub-millisecond `shiftTimestampBy`, `windowSize` < 1, unknown or unconfigurable plugins, payload-scope plugins named in `steps` (rejected by `@PluginImplName(RecordTransformService.class)`), and duplicate service names. | `RecordManipulation#initialize`, `validateErrorPolicy`; `RecordManipulationTest`, `RecordManipulationConfigBindingTest` |
| FR-CFG-06 | Plugins are resolved by implementation name through the proxy's plugin framework at startup; `services` are created via `ServiceFactory` at startup — each `create` receiving a `ServiceInitializationContext` that delegates plugin discovery to the runtime (`ServiceInitializationContextImpl`) — and closed after the steps, in reverse order of creation. | `createServices`, `ServiceInitializationContextImpl`, `Init`; `PluginDiscoveryTest`, `InitTest`, `RecordManipulationTest` |
| FR-PIPE-01 | While no failure is pending every step runs on every matched record, in order, seeing the edits accumulated before it; while a failure is standing a step's `recover` runs instead — the default leaves the failure standing — and `transform` is not invoked. A failure inside a manipulation's block skips the remainder of that block only; at the block's end an unabsorbed failure falls to that manipulation's `onError` (block scope). A drop edit ends the whole pipeline: later steps do not run. | `RecordFold`; `RecordFoldTest` |
| FR-PIPE-02 | Edits compose key/value last-writer-wins, header patches in call order, later wholesale replacement superseding. | `RecordEdit#andThen` (`manipulation-core`) |
| FR-PIPE-03 | A step whose `recover` completes normally while a failure is standing absorbs it (first absorber wins); a failure that survives its block falls to the block's `onError` catch — `passthrough` contributes nothing from that block and the pipeline proceeds on the record as of the block's start. | `RecordFold`; `firstAbsorberWins`, `aFailureInOneBlockSkipsOnlyThatBlockAndTheNextBlockAppliesToTheRawRecord` |
| FR-PIPE-04 | A throw / exceptional stage / null result becomes a `StepFailure` with 0-based pipeline index and plugin name; non-`TransformException` causes are permanent. | `RecordFold`; `RecordFoldTest` |
| FR-PIPE-05 | A drop on `INTO_CLUSTER` fails the record permanently — rejected at startup, and the pipeline rejects a produce-side `RecordEdit.drop()` if one is constructed anyway. Any drop edit short-circuits the rest of the pipeline. | `validateErrorPolicy`; `RecordFold` |
| FR-PIPE-06 | `StepInput` exposes topic, partition, subject, batch, wire record metadata and `resolved()` (total; throws only on an accumulated drop edit), byte-identical to the encoder's output. | `StepInput`, `StepInputImpl`; `RecordEditParityTest` (`manipulation.filter.engine`) |
| FR-PIPE-07 | At most `windowSize` records per partition per transformation pass in flight; one slot per record across all steps. | `AsyncTransformDriver` (`manipulation.filter.engine`), `Init` |
| FR-ENG-01 | Unedited batches are copied byte-for-byte; unedited records in edited batches are spliced byte-identical; all-keep manipulations leave messages byte-identical. | `engine.BatchEncoder`; `matchingAllKeepManipulationProducesByteEqualRecords` |
| FR-ENG-02 | Encoding preserves offsets, producer id/epoch, base sequence (carried implicitly by the batch-header copy), transactional flag and partition leader epoch; drop survivors keep offsets; all-dropped batches are retained empty. | `engine.BatchEncoder`, `BatchEdit` (`manipulation-core`); `fetchDropRemovesRecordAndPreservesSurvivorOffsets`, `droppingEveryRecordRetainsEmptyBatch` (ITs) |
| FR-ENG-03 | Control batches are copied verbatim, never decoded. | `engine.BatchTransform`, `engine.RecordFrames`; `commitTransactionControlBatchIsCopiedThroughVerbatim` |
| FR-ENG-04 | Batches are emitted in wire order regardless of completion order. | `engine.AsyncTransformDriver`; `emitsBatchesInOrderDespiteScrambledCompletion` (`manipulation-it` `OrderingIT`) |
| FR-BATCH-01 | `compressionType` re-encodes as `none`/`gzip`/`snappy`/`lz4`/`zstd` (`preserve` default); `shiftTimestampBy` adds a whole-millisecond delta. | `engine.BatchEncoder`, `BatchEdit` (`manipulation-core`); `RecompressionIT` |
| FR-RES-03 | Decode enforces `decompressedBatchLimitBytes` (64 MiB) and `maxRecordsPerBatch` (10 000) *before* materialising offending bytes; YAML keys live under `resourceControl` (the engine receives them via `TransformOptions`/`DecodeLimits`). | `engine.RecordStreamDecoder`, `engine.DecodeLimits`, `engine.TransformOptions`; `recordDeclaringGiganticBodyIsRefusedBeforeAnyAllocation` |
| FR-ERR-01 | The policy in effect for a surviving failure is the failing step's manipulation's `onError` (its block's catch), else the filter-wide default (`fail`). | `RecordFold#policyOf` |
| FR-ERR-02 | `fail` forwards nothing and writes back nothing; the proxy closes the connection. | `RecordManipulationFilter`; `FailClosedIT#failPolicyClosesTheConnectionAndForwardsNothing` |
| FR-ERR-03 | Produce `respond` short-circuits the request: guilty partitions get `INVALID_RECORD` + `recordErrors` (permanent) or `UNKNOWN_SERVER_ERROR` (temporary); non-guilty partitions get `INVALID_RECORD` if any failure was permanent, else `UNKNOWN_SERVER_ERROR`. | `ProduceShortCircuit#build` |
| FR-ERR-04 | Fetch/share-fetch `respond` rewrites only failed partitions (`records=null`, category error code); `drop` (fetch only) excises the record; `passthrough` discards the failing manipulation's edits only (other manipulations still apply); with a single matching manipulation the untouched record is forwarded. | `RecordManipulationFilter#finishFetchStyleResponse`; `FetchSideIT`, `MultiManipulationIT` |
| FR-ERR-05 | Failures not attributable to a step (decode caps, engine errors) always behave as `fail`. | `terminalPolicyOf` |
| FR-ERR-06 | The permanent/temporary category survives step boundaries, `ApplyTo` and `Chain`, including subclasses. | `ApplyToTest` (`manipulation-steps`), `ChainTest` (`manipulation-steps`) |
| FR-RES-01 | An estimated charge per matched message (`compressedSize × compressionRatio × outputToInputSizeRatio`, saturating) is reserved from the filter definition's `InflightBudget` before processing and released after forwarding, on every path — a reservation, not a heap quota; unmatched messages are never charged. The permit is byte-denominated and covers the estimated reservation of the work. | `withBudget`, `MessageCharge`, `filter.budget.InflightBudget.acquire`, `filter.budget.BudgetPermit.close`; `unmatchedMessageIsNotCharged`, `BudgetThrottleIT` (`manipulation-it`) |
| FR-RES-02 | An exhausted pool queues acquisitions in strict FIFO; a request larger than the pool is admitted only when the pool is genuinely idle; partial grants do not exist. | `filter.budget.InflightBudget`; `waitersAreGrantedInFifoOrder` |
| UC-9 | When the budget is exhausted, clients are throttled (reads paused via the proxy's deferred-stage machinery) rather than the proxy exhausting memory. | `manipulation.budget.waiters`, `.acquire_wait`; `BudgetThrottleIT` (`manipulation-it`) |
| NFR-SAFE-01 | Fail closed: nothing partly processed is emitted. | `RecordManipulationFilter`; `FailClosedIT` |
| NFR-SAFE-02 | `passthrough` is opt-in, never default; configuration errors fail startup. | `ErrorPolicy` (`config`); `proxy-user-reference.adoc#startup-validation` |
| NFR-PERF-01 | Steps do not block the assembly thread; stages may complete on any thread and are marshalled back to the assembly executor. | `RecordManipulationFilter`; `TransformOptions#executor` |
| NFR-RES-01 | Record-processing memory is bounded by `resourceControl.inflightBudgetBytes` (default 128 MiB) by admission, never by dropping records — the reservation is an *estimate* (`compressedSize × compressionRatio × outputToInputSizeRatio`, saturating), not a heap quota, and `available()` may read negative while an oversized acquisition is outstanding; waiters never time out (the proxy's ~20 s deferred-stage timeout is the enclosing design's backstop, not this module's); decode caps (`decompressedBatchLimitBytes`, `maxRecordsPerBatch`) are the decompression-bomb backstop. | `ResourceControl`, `MessageCharge` (`manipulation-filter`), `filter.budget.InflightBudget`, `manipulation.filter.engine.RecordStreamDecoder` |
| NFR-OBS-01 | Publishes `manipulation.core.record`, `manipulation.errors{policy,category}`, `manipulation.absorbed{absorber,category}`, `manipulation.name_mapping_failures` (tagged `virtual_cluster`, `direction`) — no record content in tags — and the budget meters `manipulation.budget.permits_held`, `.waiters`, `.acquire_wait`, `.releases` on the Micrometer global registry (no per-tenant/per-topic tags — cardinality is bounded). | `ManipulationMetrics`, `filter.budget.BudgetMetrics` |
| NFR-OBS-02 | Every failure is logged at WARN with topic, partition, direction, policy, category, stepIndex and plugin; every absorption is logged at WARN (once per failed block) with the origin attribution (stepIndex, plugin) and the absorber's attribution (policy, or absorber and absorberStepIndex). | `reportFailure`, the `FailureReporter` in `recordTransformFor` |

Collaborates on: FR-PLG-01 (`ApplyTo` and its YAML binding `ApplyToConfig` live in `manipulation-steps`).

## Threat model

**Trusted:** the Proxy User (configuration file, plugin selection, credentials in it), the proxy runtime — and
plugins, first- and third-party, anywhere on the classpath (the Proxy User owns the classpath; that ownership is
the project's accepted top-level risk, see Architecture and decisions). **Untrusted:** Kafka clients and brokers
(messages, principals, topic ids), and everything downstream they touch.

| Threat | Mitigation |
|---|---|
| Decompression bomb (tiny wire record → gigabytes materialised) | `manipulation.filter.engine.RecordStreamDecoder` pre-flight: byte and record-count caps checked before materialisation; `DecompressionLimitException` fails the batch |
| Hostile nested-message batch (huge nested count) | Same pre-flight counts nested messages without materialising them |
| Batch claims vs reality mismatch (magic, counts, CRCs) | Decoder validates; CRC failure or inconsistency fails the batch — never emitted |
| Legacy (magic < 2) batches mis-encoded after edits | Legacy batches with a non-keep edit fail closed; delete-horizon batches with timestamp edits fail closed |
| Hostile records (bombs, overlong batches) | Engine decode caps (`manipulation.filter.engine`) + estimated reservation gate before processing + window bound; failures fail closed |
| Oversized compressed batch exhausting retained memory | Bounded by `windowSize` reads-ahead plus the currently open batch; pair with the `InflightBudget` reservation (below) for a process-wide bound |
| Client floods proxy exhausting memory | `InflightBudget` admission pauses socket reads (deferred-stage); oversized messages admitted only when the pool is idle; never drops data to shed load |
| Attacker triggers topic-id mapping failure to evade manipulation | Affected topics are left **untouched** (fail closed for enforcement is a Proxy User choice — silently applying was judged worse) and the counter `manipulation.name_mapping_failures` increments |
| Client-facing error side channels (what may leak in `recordErrors`) | KIP-467 `recordErrors` carry the failure *message* for permanent failures — record content (values, or property names via locators) must never appear in them; messages are logs-accessible too, so the same rule covers PII in logs; artifacts synthesize messages (keyword + location), and plugin authors must not relay validator/decoder text; see the plugin-developer guide, "What a failure message may not contain" |
| Anonymous / unauthenticated clients matching principal filters | `clientSubject` never matches anonymous clients; absence means "all clients" explicitly |
| Metric label cardinality (topic names as tags) | Deliberately absent: tags are `virtual_cluster`, `direction`, `policy`, `category`, `absorber` only; `absorber` draws from configured names (plugin names, policy wire names), never record content |
| A presence-aware plugin deletes, rewrites or synthesizes a member (`Result.Clear` a present member, `Value(Null)`, gates) | By design — presence handling is the plugin's job; classpath ownership is the accepted risk (see Architecture and decisions) |

**Not a boundary:** plugins vs proxy — a plugin can do anything; the filter's job is narrowing *what the edit
surface can express* (offsets/producer state are not editable), not sandboxing code.
**Not a boundary:** the registry (via `ServiceFactory`) is reachable and stateful; outages surface as temporary
failures (`UNKNOWN_SERVER_ERROR`) — the filter does not hide them.

## Architecture and decisions

- **The engine is host-only.** The bounded-window driver and the byte-splicing encoder live in
  `manipulation.filter.engine` — ported, not redesigned, from the Kroxylicious investigation. The covered views and
  edit model stay in `manipulation-core`; the internals both sides need are `manipulation-core`'s
  `core.internal` package (never covered, never for plugins).
- **The classpath is the accepted top-level risk.** Plugins — first- and third-party — are trusted; vetting,
  signing and distribution are deployment concerns, this module has no opinion. Untrusted inputs (records, registry
  responses, schema text) keep their existing bounds. The same statement lives in `manipulation-core`'s and
  `manipulation-plugin-parent`'s architecture notes.
- **Bugs are not adversaries.** A throwing/misbehaving step maps to a permanent, step-attributed failure (the
  category channel is preserved verbatim); an unattributable failure, a produce-side `drop` or a misconfigured
  knob fails closed loudly — at startup or by closing the connection, never silently. A failure record, partial
  forward, or a swallowed `passthrough` is engineering behaviour with tests (`RecordFoldTest`, `FailClosedIT`,
  `MultiManipulationIT`), not a threat mitigation. A misbehaving pipeline can stall or corrupt its own records —
  bounded by `windowSize` and the budget — but the engine's invariants hold.
- **Compile once, at startup.** `Manipulation` records → `CompiledManipulation`; nothing is re-parsed per record.
- **Direct concatenation, no indirection layers.** All matching manipulations produce one batch transform (per
  `then.compressionType`/`then.shiftTimestampBy`, last-writer-wins per axis) and one record pipeline; per-record
  steps see the accumulated outcome of everything before them. Each manipulation is an implicit failure block:
  a failure skips only that block's remaining steps, and the block's `passthrough` catch discards only that
  block's edits, so one manipulation's redaction survives another's failure (#25).
- **`ApplyTo` is the one seam between scopes** (it lives in `manipulation-steps`). A record-scope step applies
  one payload-scope plugin to one member; nested failures keep their permanent/temporary category
  (`ApplyTo.viaFailure` preserves the case; anything else is permanent). Keeps configuration flat; chains nest
  one level (`Chain` refuses nesting at startup).
- **Two scopes of error policy deliberately asymmetric.** `drop` exists only fetch-side; produce-side drops are
  rejected at startup *and* at the pipeline. `respond` short-circuits produce (broker never sees the request → no
  broker-side duplicates on client retry) and error-codes only guilty partitions fetch-side.
- **Everything un-attributable is `fail`.** Decode caps, engine errors, plugin bugs at the pipeline level: never
  `respond`/`passthrough` by default — closing the connection is the only safe ambient behaviour.
- **Fail-closed transaction of work per partition.** Each partition completes with transformed records *or* an
  error; unmatched partitions are never written back; `fail` policy writes nothing back at all.
- **Metrics through the micrometer global registry** (resolves via the proxy's registry at runtime), counters and
  gauges created per message are cheap — the registry caches by name and tags.
- **Budget before buffers.** `withBudget` reserves the saturating estimated charge before `bufferFactory` runs;
  grants marshal onto the assembly executor; the permit closes in `whenComplete` of the whole operation, including
  forwarding.
- **KIP-467-aware short circuit.** `recordErrors` name the offending position (0-based, wire order) — required for
  clients to re-drive only the poisoned records.

## Using it

Proxy Users: [manipulation-docs/proxy-user-reference.adoc](../manipulation-docs/proxy-user-reference.adoc) is the configuration reference — schema,
selection semantics, error handling, resource control, metrics. Plugin developers: read
[manipulation-docs/plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc) and the `core.record` package documentation; this
module is not an API surface for them. This repo's own plugins (`manipulation-steps`,
`manipulation-format-json-jackson2`, `manipulation-format-avro-generic`) are the worked examples.

## See also

- [manipulation-docs/proxy-user-reference.adoc](../manipulation-docs/proxy-user-reference.adoc) — the Proxy User's reference
- [manipulation-docs/plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc) — plugin development
- `manipulation-core` — the views, edit model and plugin contracts the engine operates on (the covered surface)
- `manipulation-plugin-parent` / `manipulation-steps` — the general-purpose plugins (`ApplyTo`, gates, `Chain`, …) this filter hosts
