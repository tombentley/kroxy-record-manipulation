# 0003. Fail closed; the `onError` terminal policy is explicit and direction-validated

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §3 principle 5, §4.4, P2, P8 (deleted; see
git history)

## Context

A record pipeline that emits partially transformed data (half-masked, a missing signature) is worse
than one that refuses to forward. Kafka clients do give us ways to report per-record rejection on
produce (KIP-467), and on fetch it can be acceptable to drop a record.

## Decision

- **Nothing partial, ever.** Any step failure fails the partition's transform atomically. The
  default, `onError: { policy: fail }`, closes the connection without forwarding anything.
- `onError` is always a map (`policy` is the discriminant), set as a filter default and overridable
  per manipulation. The direction × policy matrix is validated at startup:

  | policy | produce | fetch / share-fetch |
  |---|---|---|
  | `fail` (default) | connection closed | connection closed |
  | `drop` | rejected at startup | the record is excised |
  | `respond` | KIP-467 response (below) | failed partition rewritten `records=null` + `errorCode`; sibling partitions deliver |
  | `passthrough` | raw record forwarded, WARN + metric | same |

- Produce `respond` follows the KIP-467 / `kroxylicious-record-validation` shape. The request is not
  forwarded, and every partition gets `INVALID_RECORD`. Each guilty partition carries `recordErrors`
  whose `batchIndex` is the offending record's position *within its batch*. Temporary failures
  (ADR 0009) get `UNKNOWN_SERVER_ERROR` and no `recordErrors`: the request is retriable, and the
  broker never saw it.
- `passthrough` is explicit and never the default, and is always logged and counted.
- A record-scope step that emits a drop on the produce path is rejected at the pipeline boundary.
- A failure that cannot be attributed to a step (a decode cap trips, an engine failure) fails the
  message whatever the policy.
- Legacy (magic < 2) batches that carry a non-keep edit fail closed with attribution, rather than
  inheriting the investigation code's silent discard of the edit.

## Consequences

- New plugins and code paths inherit the rule (also stated in `CONTRIBUTING.md`).
- Open questions that may refine this ADR: #2 (the legacy-batch default), #5 (only the first failing
  record per partition is named), #6 (`OnError`-absorbed failures are unobserved), #23 (filter-level
  retry/backoff for temporary failures), #25 (error handling must be compositional).
