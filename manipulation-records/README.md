# manipulation-records

The engine: views and edits over Kafka record batches, a byte-splicing encoder, and an asynchronous,
bounded-window driver. This is the layer that owns offsets, producer state, compression and memory bounds, so
plugins never have to.

## What this module does

`manipulation-records` decodes record batches off the wire into zero-copy views (`BatchView`, `RecordView`),
lets the caller decide per-record edits (`RecordEdit`, `BatchEdit`), and re-encodes them — preserving wire
semantics (offsets, producer id/epoch, base sequence, transactional flag, partition leader epoch, control
batches) so the output is indistinguishable from a producer-written batch. Unedited input passes through
byte-for-byte. It is also usable directly as a library, independent of the filter.

It is ported from the Kroxylicious record-manipulation investigation; the ported files retain the Kroxylicious
Authors copyright headers (see `CONTRIBUTING.md` and `etc/license-kroxylicious.txt`).

## Public API

**Public, frozen API** — the module's package `io.github.tombentley.kroxylicious.manipulation.records` is one of
the two API modules covered by the SPI-compatibility policy. Binary compatibility is enforced by the `api-compat`
japicmp profile in CI from the first release onward; evolution is additive-only within a major line. See
[docs/spi-compatibility.adoc](../docs/spi-compatibility.adoc) ("policy at a glance").

The module depends directly on Kroxylicious's **internal** record model
(`io.kroxylicious.kafka.common.record.internal.*`), which carries no stability promise; the pinned
`kroxylicious.version` must match the Kroxylicious deployment you run. The vendored Kroxylicious record model is
re-exposed here at normal (compile) scope — it is the seam `manipulation-spi` avoids re-exposing.

Javadoc is the contract — see the package documentation (`RecordFrames`, `TransformOptions`) for the shape of
use; unspecified behaviour is unspecified on purpose.

## Requirements

Requirements localised from the requirements document (IDs stable; wording corrected where the source was
imprecise — see notes). Evidence cites classes and tests in this module unless stated.

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-ENG-01 | Unedited batches are copied byte-for-byte; unedited records in edited batches are spliced byte-identical; all-keep manipulations leave messages byte-identical. | `BatchEncoder`; `matchingAllKeepManipulationProducesByteEqualRecords` |
| FR-ENG-02 | Encoding preserves offsets, producer id/epoch, base sequence, transactional flag and partition leader epoch; drop survivors keep offsets; all-dropped batches are retained empty. | `BatchEdit`; `fetchDropRemovesRecordAndPreservesSurvivorOffsets`, `droppingEveryRecordRetainsEmptyBatch` (ITs) |
| FR-ENG-03 | Control batches are copied verbatim, never decoded. | `BatchTransform`; `commitTransactionControlBatchIsCopiedThroughVerbatim` |
| FR-ENG-04 | Batches are emitted in wire order regardless of completion order. | `AsyncTransformDriver`; `emitsBatchesInOrderDespiteScrambledCompletion` (`manipulation-it` `OrderingIT`) |
| FR-BATCH-01 | `compressionType` re-encodes as `none`/`gzip`/`snappy`/`lz4`/`zstd` (`preserve` default); `shiftTimestampBy` adds a whole-millisecond delta. | `BatchEdit`, `BatchEncoder`; `RecompressionIT` |
| FR-PIPE-07 | At most `windowSize` transforms in flight per batch pass, one slot per record; completions are marshalled back onto the assembly executor. | `AsyncTransformDriver`, `TransformOptions`; `oneWindowSlotIsOccupiedPerRecordAndStepsNeverOverlapForTheSameRecord` |
| FR-RES-03 | Decode enforces `decompressedBatchLimitBytes` (64 MiB) and `maxRecordsPerBatch` (10 000) *before* materialising offending bytes; YAML keys live under `resourceControl` (the engine receives them via `TransformOptions`/`DecodeLimits`). | `RecordStreamDecoder`, `DecodeLimits`; `recordDeclaringGiganticBodyIsRefusedBeforeAnyAllocation` |
| NFR-PERF-03 | Views are zero-copy and valid only during one invocation; unchanged members are not re-encoded. | `BatchView`, `RecordView`, `ResolvedRecord` |
| NFR-COMPAT-01 | This module evolves additively within a major; the `api-compat` japicmp gate breaks the build on binary incompatibility or semver violation, 0.x included. | `pom.xml`; `docs/spi-compatibility.adoc#what-the-gate-checks` |

*Corrected wordings:* FR-PIPE-07's "per partition" is an idealisation — the bound applies per transformation
pass (one driver per partition per message, `windowSize` slots each). FR-RES-03's key placement (`resourceControl`)
and the two `compressionRatio`/`outputToInputSizeRatio` reservation multipliers were omitted from the source
document; both live here. FR-ENG-02's "base sequence" is carried implicitly by the batch-header copy rather than
field-by-field. *Rejected as written:* NFR-BUILD-02 (every package must have `package-info.java`) was false when
surveyed and is now satisfied — see `CONTRIBUTING.md`.

Collaborates on: FR-PIPE-01…06 (the engine executes the pipeline; the fold lives in `manipulation-filter`),
FR-ERR-05 (decode/engine failures surface as unattributable failures → `fail`), NFR-SAFE-01 (fail closed).

## Threat model

**Trusted:** the owning framework's assembly thread and its executor; plugins invoked through the engine, within
their validity window. **Untrusted:** the record bytes on the wire, the Kafka clients that produced them, and the
brokers that store them.

| Threat | Mitigation |
|---|---|
| Decompression bomb (tiny wire record → gigabytes materialised) | `RecordStreamDecoder` pre-flight: byte and record-count caps checked before materialisation; `DecompressionLimitException` fails the batch |
| Hostile nested-message batch (huge nested count) | Same pre-flight counts nested messages without materialising them |
| Batch claims vs reality mismatch (magic, counts, CRCs) | Decoder validates; CRC failure or inconsistency fails the batch — never emitted |
| Record mutation breaking transactional/offset invariants | Offsets, producer id/epoch, base sequence, transactional flag, leader epoch are not editable; control batches copied verbatim |
| Legacy (magic < 2) batches mis-encoded after edits | Legacy batches with a non-keep edit fail closed; delete-horizon batches with timestamp edits fail closed |
| Plugin writes through a read-only view | Views are read-only; `put`/`compact` throw `ReadOnlyBufferException` |
| Plugin retains a view past its validity window | Not enforceable by the engine — *no mitigation*; views share memory with the record block and will read garbage afterwards. Plugins must not retain views; this is a documented contract, not a checked one |
| Oversized compressed batch exhausting retained memory | Bounded by `windowSize` reads-ahead plus the currently open batch; pair with the `manipulation-budget` reservation for a process-wide bound |

**Not a boundary:** no CPU accounting (compression work is unbounded; the budget bounds memory, not cycles).
**Not a boundary:** this module does not authenticate or authorise anything — it is a dumb-but-strict byte machine.

## Architecture and decisions

- **Ported, not redesigned.** `BatchView`/`RecordView`/`BatchEdit`/`RecordEdit` and friends are ported from the
  Kroxylicious investigation (they keep the Kroxylicious Authors headers) — the wire format knowledge stays where
  it was already paid for.
- **Zero-copy views over owned memory.** Views slice the source `MemoryRecords`; nothing is copied until an edit
  requires it.
- **Byte-splicing encoder.** Unedited records are spliced between edited ones byte-identically — the fast path
  never re-encodes, and all-keep input is the identity function.
- **Bounded async window, ordered emission.** A record's transform starts only while fewer than `windowSize`
  transforms are outstanding for the batch; emission is per batch, in strict wire order; a slow head batch caps
  read-ahead instead of reading the whole stream into memory. The assembly executor is the only thread that mutates
  driver state; completions marshal back onto it.
- **Fail-only driver.** Any record-transform failure completes the returned stage exceptionally; later completions
  are no-ops. Nothing partial is emitted.
- **`ResolvedRecord` parity.** What a step reads from `StageInput.resolved()` is byte-identical to what the encoder
  writes — the parity test pins this.
- **`HeaderView` lives here**, unified as the one header type for engine, record scope and payload scope
  (moved from the payload SPI package in the 2026-12-15 restructure) — so neither SPI scope exposes kroxylicious
  header types.

Dependency direction: this module depends on Kroxylicious's internal record model only; it must not depend on
`manipulation-spi`, `manipulation-filter` or any plugin.

## Using it

Javadoc is the source of truth: the package documentation carries the minimal usage shape and the full
buffer-view contract (views are valid only during the record's transform; independent read-only slices; never
retain). `RecordFrames#applyAsync` takes the record editor; `TransformOptions` carries the window size, executor
and decode caps. Budget your reads: this module does not throttle itself — pair it with `manipulation-budget`
(as `manipulation-filter` does) for a process-wide memory bound.

## Testing

`RecordFramesTest`/`BatchEncoderTest`/`RecordFramesAsyncTest`/`DecodeLimitTest` (record-level semantics),
`RecordEditParityTest` (resolved == encoded), and `manipulation-it` (`OrderingIT`, `JsonMaskIT`, `FetchSideIT`)
run the engine against an in-VM Kafka behind a real proxy. Run `mvn verify` in this module, or `-pl manipulation-records`.

## See also

- [docs/plugin-author-guide.adoc](../docs/plugin-author-guide.adoc) — engine-visible behaviour from a plugin's seat
- `manipulation-spi` — the plugin contracts built on this engine
- `manipulation-budget` — the byte-permit pool the filter uses with it
