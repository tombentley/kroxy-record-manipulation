/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.budget;

import java.time.Duration;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;

/**
 * The meters published by an {@link InflightBudget}. Resolved through the micrometer global registry (which
 * caches by name), so building a budget registers the meters once and re-registering is cheap and idempotent.
 */
final class BudgetMetrics {

    /** The name of the gauge of bytes reserved right now (negative while an oversized reservation is outstanding). */
    static final String PERMITS_HELD = "manipulation.budget.permits_held";
    /** The name of the gauge of acquisitions queued and waiting for capacity. */
    static final String WAITERS = "manipulation.budget.waiters";
    /** The name of the timer recording how long queued acquisitions waited before being granted. */
    static final String ACQUIRE_WAIT = "manipulation.budget.acquire_wait";
    /** The name of the counter of permit releases. */
    static final String RELEASES = "manipulation.budget.releases";

    private final Counter releases;
    private final Timer acquireWait;

    BudgetMetrics(InflightBudget budget) {
        Gauge.builder(PERMITS_HELD, budget, InflightBudget::permitsHeld)
                .description("Bytes reserved from the inflight manipulation budget right now; negative while an oversized acquisition is outstanding.")
                .register(Metrics.globalRegistry);
        Gauge.builder(WAITERS, budget, InflightBudget::waiterCount)
                .description("The number of acquisitions queued waiting for capacity in the inflight manipulation budget.")
                .register(Metrics.globalRegistry);
        acquireWait = Timer.builder(ACQUIRE_WAIT)
                .description("How long acquisitions that could not be served immediately waited before being granted.")
                .register(Metrics.globalRegistry);
        releases = Counter.builder(RELEASES)
                .description("The number of times a permit was released to the inflight manipulation budget.")
                .register(Metrics.globalRegistry);
    }

    void recordAcquireWait(Duration wait) {
        acquireWait.record(wait);
    }

    void recordRelease() {
        releases.increment();
    }
}
