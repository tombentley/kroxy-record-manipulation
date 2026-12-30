/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.budget;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A process-wide, byte-denominated, asynchronous permit pool. The pool hands out
 * {@link BudgetPermit permits} against a fixed capacity; acquisitions that cannot be served immediately are
 * queued FIFO and completed when enough capacity has been released.
 *
 * <h2>Behaviour</h2>
 * <ul>
 *   <li>{@link #acquire(long)} never blocks the calling thread. If enough capacity exists (or the request is
 *       larger than this pool's capacity and the pool is genuinely idle, meaning every byte previously reserved
 *       has been returned) a permit is returned immediately; otherwise the acquisition is queued and its stage
 *       completes asynchronously once capacity is available.</li>
 *   <li>Waiters are granted in strict FIFO order, directly from the thread releasing capacity. A waiter is granted
 *       only when its full request fits (or the pool is idle, for an oversized request); there are no partial
 *       grants, and a waiter whose request fits is never leapfrogged by an acquisition that arrived later.</li>
 *   <li>Grants complete on the thread that released capacity, wherever that happens. Callers must marshal their
 *       continuation onto the executor that owns the work; the pool has no thread affinity.</li>
 *   <li>Permits are closed by the caller — on success <em>and</em> on failure paths — and closing a permit returns
 *       exactly the reserved bytes to the pool. Closing is idempotent.</li>
 * </ul>
 *
 * <p>The pool is deliberately dumb: it does not know which connection, tenant or manipulation a permit serves,
 * it does not true-up estimates after the fact, and it does not time out waiters — a waiter whose request can
 * never be served by this pool waits indefinitely (callers bound the wait structurally, e.g. via the proxy's
 * deferred-stage timeout). Those are features of the enclosing design, not omissions to fix here.</p>
 */
public final class InflightBudget {

    private final long capacity;
    private final AtomicLong available;
    private final AtomicInteger waiters = new AtomicInteger();
    /** Guards the FIFO queue and the grant/enqueue ordering. Held only briefly; never during callbacks. */
    private final Object fifoLock = new Object();
    private final ArrayDeque<Waiter> fifo = new ArrayDeque<>();
    private final BudgetMetrics metrics;

    /**
     * Creates a pool over {@code capacityBytes} bytes.
     * @param capacityBytes the capacity, in bytes; must be at least 1
     * @throws IllegalArgumentException if {@code capacityBytes} is less than 1
     */
    public InflightBudget(long capacityBytes) {
        if (capacityBytes < 1) {
            throw new IllegalArgumentException("capacityBytes must be at least 1, was " + capacityBytes);
        }
        this.capacity = capacityBytes;
        this.available = new AtomicLong(capacityBytes);
        this.metrics = new BudgetMetrics(this);
    }

    /**
     * {@return the capacity of this pool, in bytes}
     */
    public long capacity() {
        return capacity;
    }

    /**
     * {@return the currently unreserved bytes; negative while an oversized acquisition is outstanding}
     */
    public long available() {
        return available.get();
    }

    /**
     * {@return the number of bytes reserved right now; negative while an oversized acquisition is outstanding}
     */
    long permitsHeld() {
        return capacity - available.get();
    }

    /**
     * {@return the number of acquisitions currently queued waiting for capacity}
     */
    public int waiterCount() {
        return waiters.get();
    }

    /**
     * Acquires {@code bytes} bytes. Completes immediately if enough capacity exists (or the request is oversized
     * and the pool is genuinely idle); otherwise queues FIFO and completes on a later release. Never blocks the
     * calling thread.
     *
     * @param bytes the number of bytes to reserve; may be zero (completes immediately with a permit holding zero bytes)
     * @return the permit, once available (never null)
     * @throws IllegalArgumentException if {@code bytes} is negative
     */
    public CompletionStage<BudgetPermit> acquire(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("bytes must not be negative, was " + bytes);
        }
        if (bytes == 0) {
            return CompletableFuture.completedFuture(new BudgetPermit(this, 0));
        }
        // Fast path: lock-free, but only while no waiter is queued. If anyone is queued they must be served
        // first — a newcomer must never leapfrog them. Because the check and the reservation are not atomic,
        // the double-check below closes the gap with an enqueuer: if one slipped in, our reservation is handed
        // back for the FIFO to hand out in order.
        if (waiters.get() == 0 && tryReserve(bytes)) {
            if (waiters.get() == 0) {
                return CompletableFuture.completedFuture(new BudgetPermit(this, bytes));
            }
            unreserve(bytes);
        }
        Waiter waiter = new Waiter(this, bytes);
        synchronized (fifoLock) {
            waiters.incrementAndGet();
            fifo.addLast(waiter);
        }
        // Close the lost-wakeup window: capacity released between our failed tryReserve and our enqueue sits in
        // the pool with nobody to hand it out; drain grants it to whoever (if anyone) is head of the queue.
        drain();
        return waiter.future;
    }

    /**
     * Returns {@code bytes} bytes to the pool and grants waiters that now fit, in FIFO order. Called only by
     * {@link BudgetPermit#close()}.
     */
    void release(long bytes) {
        available.addAndGet(bytes);
        metrics.recordRelease();
        drain();
    }

    /**
     * Hands a reservation back to the pool and grants waiters, without counting a release. Used to undo a fast-path
     * reservation that lost the race with an enqueuer.
     */
    private void unreserve(long bytes) {
        available.addAndGet(bytes);
        drain();
    }

    /**
     * Attempts to reserve {@code bytes} atomically. Normal reservations require enough unreserved bytes; oversized
     * reservations (larger than this pool's capacity) are admitted only when the pool is genuinely idle, i.e. every
     * reserved byte has been returned, and drive the pool's balance negative until released. Returns true on success.
     */
    private boolean tryReserve(long bytes) {
        boolean oversized = bytes > capacity;
        for (;;) {
            long current = available.get();
            if (oversized ? current != capacity : current < bytes) {
                return false;
            }
            if (available.compareAndSet(current, current - bytes)) {
                return true;
            }
        }
    }

    /**
     * Grants queued waiters, in FIFO order, while the head's reservation fits. Every mutation is a validated CAS,
     * so this can never over-subscribe the pool; grants complete on the calling thread, after the lock is released.
     */
    private void drain() {
        List<Waiter> granted = null;
        synchronized (fifoLock) {
            for (;;) {
                Waiter head = fifo.peekFirst();
                if (head == null || !tryReserve(head.bytes())) {
                    break;
                }
                fifo.removeFirst();
                waiters.decrementAndGet();
                if (granted == null) {
                    granted = new ArrayList<>();
                }
                granted.add(head);
            }
        }
        if (granted != null) {
            for (Waiter waiter : granted) {
                waiter.grant();
            }
        }
    }

    /** A queued acquisition, waiting for capacity. */
    private static final class Waiter {

        private final InflightBudget budget;
        private final long bytes;
        private final long enqueuedAtNanos = System.nanoTime();
        private final CompletableFuture<BudgetPermit> future = new CompletableFuture<>();

        private Waiter(InflightBudget budget, long bytes) {
            this.budget = budget;
            this.bytes = bytes;
        }

        private long bytes() {
            return bytes;
        }

        private void grant() {
            budget.metrics.recordAcquireWait(Duration.ofNanos(System.nanoTime() - enqueuedAtNanos));
            future.complete(new BudgetPermit(budget, bytes));
        }
    }
}
