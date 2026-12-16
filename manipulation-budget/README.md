# manipulation-budget

The process-wide, byte-denominated, asynchronous permit pool that bounds how much memory the manipulation filter
attributes to records in flight — over-subscription becomes client throttling, not heap exhaustion.

## What this module does

`manipulation-budget` provides `InflightBudget`, a fixed-capacity pool of byte permits, and `BudgetPermit`, a
closeable reservation against it. Acquisitions complete asynchronously: immediately when capacity exists, or once
enough has been released. When the pool is exhausted, acquisitions simply don't complete yet — callers (the filter)
rely on that non-completion through the proxy's deferred-stage machinery to pause socket reads.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. Nothing
outside this repository should link against it. Javadoc is the contract — the package documentation carries the
full acquisition/FIFO/permit semantics and is deliberately precise (it is the whole contract).

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-RES-01 | A reservation is taken before processing and released after forwarding, on every completion path; the permit is byte-denominated and covers the estimated reservation of the work. | `InflightBudget.acquire`, `BudgetPermit.close`; `BudgetThrottleIT` (`manipulation-it`); `withBudget` in `manipulation-filter` |
| FR-RES-02 | An exhausted pool queues acquisitions in strict FIFO; a request larger than the pool is admitted only when the pool is genuinely idle; partial grants do not exist. | `InflightBudget`; `waitersAreGrantedInFifoOrder` |
| NFR-RES-01 | Record-processing memory is bounded by `resourceControl.inflightBudgetBytes` (default 128 MiB) by admission, never by dropping records; decode caps (`decompressedBatchLimitBytes`, `maxRecordsPerBatch`) are the decompression-bomb backstop. | `ResourceControl`, `MessageCharge` (`manipulation-filter`), `RecordStreamDecoder` (`manipulation-records`) |
| NFR-OBS-01 | Exposes `manipulation.budget.permits_held`, `.waiters`, `.acquire_wait`, `.releases` on the Micrometer global registry (no per-tenant/per-topic tags — cardinality is bounded). | `BudgetMetrics` |

*Corrected wordings:* the source requirement reads as a hard byte bound; as built, the reservation is an
*estimate* (`compressedSize × compressionRatio × outputToInputSizeRatio`, saturating) — a reservation, not a heap
quota, and the pool's `available()` may read negative while an oversized acquisition is outstanding. The pool has
**no timeout on waiters**: a waiter may queue indefinitely; the proxy's ~20 s deferred-stage timeout closing the
connection is the enclosing design's backstop, not this module's. Both corrections are deliberate and documented
in `InflightBudget`'s javadoc.

Collaborates on: FR-PIPE-07 (the window lives in the engine; the budget is the process-wide counterpart).

## Threat model

**Trusted:** the owning filter and its assembly executors; components that release permits honestly (they hold
`AutoCloseable`s for a reason). **Untrusted:** record bytes and client behaviour — an adversarial producer can
*drive demand* on the budget; the budget's job is to degrade that into throttling, never into unbounded memory.

| Threat | Mitigation |
|---|---|
| Adversarial large/overlong requests inflate in-flight memory | Reservation-before-processing; non-completing acquisitions pause reads via deferred-stage machinery; oversized-only-when-idle rule prevents a giant message from deadlocking a busy pool |
| Slow drain → waiter starvation of small requests | Strict FIFO grants; small waiters behind a big waiter cannot leapfrog — but a big waiter *ahead* of them does hold them up (accepted head-of-line) |
| Permit leak (caller forgets close on an error path) | `BudgetPermit.close()` is idempotent and required on every path (javadoc); `manipulation-filter.withBudget` closes on success, failure and body-exception paths alike |
| Permit double-release corrupting accounting | Idempotent close by construction (`AtomicBoolean`); double close releases nothing |
| Unbounded metric cardinality via tags | Budget metrics carry no tags; safe to scrape per proxy instance |
| Waiters queued forever (pool drained by leak elsewhere) | *No mitigation in this module* — waiters never time out; the proxy's deferred-stage timeout is the system-level backstop; operators alert on `acquire_wait` growth |

**Not a boundary:** no isolation *between tenants* — the pool is process-wide per filter definition; a flooding
client throttles itself and its neighbours. Sizing guidance is an operator concern (`operator-reference.adoc`).

## Architecture and decisions

- **Reservation before work, always.** Permits are acquired before any buffer for the message is allocated;
  the estimated charge derives from wire size with `compressionRatio` (compressed batches expand) and
  `outputToInputSizeRatio` (the encoded output adds headroom), with a saturating sum — never a silent
  under-reserve below 1×.
- **Async, never blocking.** `acquire` never parks the caller; grants complete wherever the release happens.
  Callers marshal continuations onto their own executor.
- **FIFO with an oversized-admission rule.** The one carve-out to strict FIFO is a request larger than the
  pool: it is granted only when the pool is genuinely idle (nothing held, no waiters), so it can never starve
  a busy pool nor deadlock waiting for more capacity than exists.
- **Byte-denominated, not permit-denominated.** Capacity is bytes; zero-byte acquisitions complete immediately.
- **`BudgetPermit` is the whole API** for callers outside this package: acquire → use → close.

## Using it

Javadoc is the contract — see `InflightBudget` (acquisition, FIFO, oversized admission, no-timeout note) and
`BudgetPermit` (close idempotence; close on *every* path, including failures). Typical callers hold the permit in
try-with-resources across the forwarding of the message. If you find yourself waiting on an acquisition with a
timeout, that timer belongs to the enclosing design (deferred-stage), not here.

## Testing

`InflightBudgetTest` (grant/FIFO/oversized/waiter accounting), plus `BudgetThrottleIT` in
`manipulation-it` (end-to-end throttling through a real proxy). Run `mvn verify -pl manipulation-budget`.

## See also

- [docs/operator-reference.adoc#resource-control](../docs/operator-reference.adoc#resource-control) — sizing and the operator knobs
- `manipulation-filter` — the caller: `MessageCharge`, `withBudget`
