/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.budget;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A permit for a number of bytes reserved from an {@link InflightBudget}. Close the permit when the work the
 * permit covers is complete — including on failure paths; the whole point of the accounting is that every path
 * that allocated releases.
 *
 * <p>Closing is idempotent: the second and subsequent closes do nothing. Closing returns exactly the reserved
 * number of bytes to the pool, wherever the close happens.</p>
 *
 * @see InflightBudget
 */
public final class BudgetPermit implements AutoCloseable {

    private final InflightBudget budget;
    private final long bytes;
    private final AtomicBoolean closed = new AtomicBoolean();

    BudgetPermit(InflightBudget budget, long bytes) {
        this.budget = budget;
        this.bytes = bytes;
    }

    /**
     * {@return the number of bytes this permit reserved}
     */
    public long bytes() {
        return bytes;
    }

    /**
     * {@return true if this permit has been closed and no longer holds any bytes}
     */
    public boolean isClosed() {
        return closed.get();
    }

    /**
     * Returns the reserved bytes to the pool, waking waiters that now fit. Closes this permit for good;
     * subsequent closes are no-ops.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            budget.release(bytes);
        }
    }
}
