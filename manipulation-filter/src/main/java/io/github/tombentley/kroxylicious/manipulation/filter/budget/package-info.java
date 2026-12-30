/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * A process-wide, byte-denominated, asynchronous permit pool bounding the memory attributable to record
 * processing in the proxy.
 *
 * <h2>What this is for</h2>
 * <p>Record manipulation over-subscribes or it doesn't, but either way the proxy's memory headroom is the one
 * resource a bug or an adversarial payload can exhaust on every connection at once. This package provides the
 * accounting primitive: an {@link io.github.tombentley.kroxylicious.manipulation.filter.budget.InflightBudget} that hands
 * out byte-denominated permits against a fixed capacity, and completes acquisitions asynchronously when enough
 * capacity exists. When the pool is exhausted, an acquisition simply does not complete yet — callers rely on
 * that outwardly-visible non-completion (via the proxy's deferred-stage machinery) to pause socket reads, so
 * over-subscription manifests as client throttling rather than as unbounded heap growth.</p>
 *
 * <h2>Contract</h2>
 * <ul>
 *   <li>Acquisition never blocks the calling thread. {@code acquire} either completes immediately (capacity
 *       available) or queues the request; it never waits, parks or spins the caller.</li>
 *   <li>Waiters are granted in strict FIFO order, directly from the thread releasing permits, so a slow release
 *       grants the oldest waiter whose request fits before anyone else is considered. A waiter is granted only
 *       when enough capacity exists (or, for a waiter larger than the pool's capacity, when the pool is genuinely
 *       idle); partial grants do not exist.</li>
 *   <li>Permits are closed by the caller when the work they cover is done — including on failure paths — and
 *       closing a permit returns its bytes to the pool. Closing is idempotent; a double close releases nothing.</li>
 *   <li>Grants complete wherever the releasing call happens. Callers must not assume a grant is delivered on the
 *       thread that made the request; marshal continuations onto the executor that owns the work (as this library's
 *       callers do).</li>
 *   <li>The pool has no thread affinity and no fairness niceties beyond FIFO: it does not know which connection,
 *       tenant or manipulation a permit will serve.</li>
 * </ul>
 *
 * <p>Unspecified on purpose: the order in which concurrent non-competing acquisitions complete, the exact
 * granularity of accounting, and any behaviour not stated here — the implementation is free to change.</p>
 */
package io.github.tombentley.kroxylicious.manipulation.filter.budget;
