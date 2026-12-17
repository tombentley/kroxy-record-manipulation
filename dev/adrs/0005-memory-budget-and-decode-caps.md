# 0005. A process-wide byte budget throttles clients; decode-time caps stop bombs before allocation

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10; header caps added 2026-12-16)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` P9 (deleted; see git history), from
`../kroxy-dm/plan-allocation.md`; `3106e83`, `f9254b1`

## Context

Record processing materialises decompressed batches and per-record work. Over-subscription must
throttle clients, not exhaust the proxy's heap, and attacker-controlled size fields must not drive
allocation.

## Decision

- **Layer A — the global budget.** There is one process-wide `InflightBudget`, an asynchronous FIFO
  byte-permit pool created by the filter factory:
  - A newcomer never leapfrogs a queued waiter.
  - An item larger than the whole pool is admitted only when the pool is idle, and never rejected.
  - Release is idempotent. There is no true-up.
  - Before work begins, the filter reserves a saturating per-message estimate: compressed size ×
    `compressionRatio` (uncompressed batches exact), then × `outputToInputSizeRatio`. The permit is
    released after the whole operation, including forwarding.
  - Waiting is enforced through the runtime's deferred-stage auto-read pause (ADR 0001). Clients are
    throttled; nothing is dropped. Messages no manipulation matches are never charged.
- **Layer B — decode-time caps.** A bounded decoder checks declared sizes against the remaining
  budget *before* allocating anything proportional to them. The caps are
  `decompressedBatchLimitBytes`, `maxRecordsPerBatch`, a header-count pre-scan charged against the
  decompressed budget, and a per-record header cap. Counting input streams were rejected: upstream
  `DefaultRecord.readFrom` allocates from the declared size before reading. Exceeding a cap fails
  the message (unattributable ⇒ `fail`, ADR 0003).
- Plugins never see the budget.
- Deliberately deferred: engine-level acquisition, Layer C (#8); per-connection fairness (#7 —
  `perConnectionBudgetBytes` is deliberately absent, and unknown keys are rejected); configurable
  header limits (#26); bounding plugin allocations (#9).

## Consequences

- Sizing guidance in the Proxy User reference is anchored on the budget metrics (`permits_held`,
  `waiters`, `acquire_wait`) and on the ~20 s deferred-stage backstop.
- If other filters ever want the budget, it is promoted to a proxy-scoped shared service rather
  than duplicated.
