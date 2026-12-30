/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.budget;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the permit pool's contract: immediate grants when capacity exists, FIFO grants under contention, the
 * oversized-acquisition rule, idempotent release, and the meters it publishes.
 */
class InflightBudgetTest {

    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void addMeterRegistry() {
        meterRegistry = new SimpleMeterRegistry();
        Metrics.globalRegistry.add(meterRegistry);
    }

    @AfterEach
    void removeMeterRegistry() {
        if (meterRegistry != null) {
            Metrics.globalRegistry.remove(meterRegistry);
        }
    }

    @Test
    void capacityMustBeAtLeastOne() {
        assertThatThrownBy(() -> new InflightBudget(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InflightBudget(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void negativeAcquisitionIsRejected() {
        var budget = new InflightBudget(10);
        assertThatThrownBy(() -> budget.acquire(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acquireCompletesImmediatelyWhenCapacityExists() {
        var budget = new InflightBudget(10);
        var permit = await(budget.acquire(6));
        assertThat(permit.bytes()).isEqualTo(6);
        assertThat(budget.available()).isEqualTo(4);
    }

    @Test
    void zeroByteAcquisitionCompletesImmediately() {
        var budget = new InflightBudget(10);
        var permit = await(budget.acquire(0));
        assertThat(permit.bytes()).isZero();
        assertThat(budget.available()).isEqualTo(10);
        permit.close();
        assertThat(budget.available()).isEqualTo(10);
    }

    @Test
    void closingReturnsBytesToThePool() {
        var budget = new InflightBudget(10);
        var permit = await(budget.acquire(6));
        permit.close();
        assertThat(budget.available()).isEqualTo(10);
    }

    @Test
    void doubleCloseReleasesNothing() {
        var budget = new InflightBudget(10);
        var permit = await(budget.acquire(6));
        permit.close();
        permit.close();
        permit.close();
        assertThat(budget.available()).isEqualTo(10);
    }

    @Test
    void queuedWaiterIsGrantedWhenCapacityIsReleased() {
        var budget = new InflightBudget(10);
        var holder = await(budget.acquire(10));
        var waiting = budget.acquire(10);
        assertThat(waiting.toCompletableFuture().isDone()).isFalse();
        assertThat(budget.waiterCount()).isEqualTo(1);
        holder.close();
        var permit = await(waiting);
        assertThat(permit.bytes()).isEqualTo(10);
        assertThat(budget.waiterCount()).isZero();
    }

    @Test
    void waitersAreGrantedInFifoOrder() {
        var budget = new InflightBudget(10);
        var holder = await(budget.acquire(10));
        var order = new CopyOnWriteArrayList<String>();
        var first = budget.acquire(4).whenComplete((p, e) -> order.add("first"));
        var second = budget.acquire(6).whenComplete((p, e) -> order.add("second"));
        var third = budget.acquire(5).whenComplete((p, e) -> order.add("third"));

        holder.close();

        assertThat(order).containsExactly("first", "second");
        assertThat(third.toCompletableFuture().isDone()).isFalse();
        assertThat(budget.waiterCount()).isEqualTo(1);
        assertThat(budget.available()).isZero();

        // the third waiter fits only once the first two are released
        await(first).close();
        await(second).close();

        await(third);
        assertThat(order).containsExactly("first", "second", "third");
    }

    @Test
    void waiterIsGrantedOnlyWhenItsFullRequestFits() {
        var budget = new InflightBudget(6);
        var roomy = await(budget.acquire(2));
        var snug = await(budget.acquire(4));
        var waiting = budget.acquire(6);

        // a partial release leaves the waiter waiting: 4 of 6 bytes free is not enough
        snug.close();
        assertThat(waiting.toCompletableFuture().isDone()).isFalse();
        assertThat(budget.waiterCount()).isEqualTo(1);

        // once the rest is released the waiter fits and is granted
        roomy.close();
        var permit = await(waiting);
        assertThat(permit.bytes()).isEqualTo(6);
        assertThat(budget.waiterCount()).isZero();
    }

    @Test
    void oversizedAcquisitionIsAdmittedImmediatelyWhenPoolIsIdle() {
        var budget = new InflightBudget(10);
        var permit = await(budget.acquire(50));
        assertThat(permit.bytes()).isEqualTo(50);
        assertThat(budget.available()).isEqualTo(-40);
        permit.close();
        assertThat(budget.available()).isEqualTo(10);
    }

    @Test
    void oversizedAcquisitionIsNotAdmittedWhileCapacityIsHeld() {
        var budget = new InflightBudget(10);
        var held = await(budget.acquire(1));
        var oversized = budget.acquire(50);
        assertThat(oversized.toCompletableFuture().isDone()).isFalse();
        assertThat(budget.available()).isEqualTo(9);
        held.close();
        var permit = await(oversized);
        assertThat(budget.available()).isEqualTo(-40);
        permit.close();
        assertThat(budget.available()).isEqualTo(10);
    }

    @Test
    void oversizedWaiterBlocksLaterAcquisitionsUntilGranted() {
        var budget = new InflightBudget(10);
        var holder = await(budget.acquire(10));
        var oversized = budget.acquire(15);
        var normal = budget.acquire(10);

        holder.close();

        // the pool is genuinely idle: the oversized head of the queue is admitted; the normal waiter stays queued
        var oversizedPermit = await(oversized);
        assertThat(budget.available()).isEqualTo(-5);
        assertThat(normal.toCompletableFuture().isDone()).isFalse();

        oversizedPermit.close();
        var permit = await(normal);
        assertThat(permit.bytes()).isEqualTo(10);
        assertThat(budget.available()).isZero();
    }

    @Test
    void newcomerDoesNotLeapfrogQueuedWaiters() {
        var budget = new InflightBudget(10);
        var holder = await(budget.acquire(10));
        var order = new CopyOnWriteArrayList<String>();
        var queued = budget.acquire(1).whenComplete((p, e) -> order.add("queued"));
        var newcomer = budget.acquire(9).whenComplete((p, e) -> order.add("newcomer"));

        holder.close();

        assertThat(order).containsExactly("queued", "newcomer");
    }

    @Test
    void grantsCompleteOnTheReleasingThread() {
        var budget = new InflightBudget(10);
        var holder = await(budget.acquire(10));
        var result = new CompletableFuture<Thread>();
        budget.acquire(10).whenComplete((p, e) -> result.complete(Thread.currentThread()));
        holder.close();
        assertThat(result.isDone()).isTrue();
        // released and completed in the test's thread; the release path grants on the releasing thread
        assertThat(result.join()).isSameAs(Thread.currentThread());
    }

    @Test
    @Timeout(30)
    void concurrentAcquisitionsNeverExceedCapacity() throws Exception {
        var capacityBytes = 64;
        var budget = new InflightBudget(capacityBytes);
        var threads = 32;
        var iterationsPerThread = 500;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        AtomicInteger inFlightBytes = new AtomicInteger();
        AtomicLong maxInFlight = new AtomicLong();
        CountDownLatch start = new CountDownLatch(1);
        List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            futures.add(executor.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < iterationsPerThread; i++) {
                        // exercises the fast path, queueing and grant paths
                        var permit = await(budget.acquire(3));
                        int inFlight = inFlightBytes.addAndGet(3);
                        maxInFlight.accumulateAndGet(inFlight, Math::max);
                        Thread.yield();
                        inFlightBytes.addAndGet(-3);
                        permit.close();
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }));
        }
        start.countDown();
        for (var future : futures) {
            future.get(20, TimeUnit.SECONDS);
        }
        executor.shutdownNow();
        assertThat(maxInFlight.get()).isLessThanOrEqualTo(capacityBytes);
        assertThat(budget.available()).isEqualTo(capacityBytes);
        assertThat(budget.waiterCount()).isZero();
    }

    @Test
    void metersReportPoolState() {
        // the meters are untagged, so this test scrubs same-name meters registered by earlier tests to make the
        // assertions independent of execution order
        scrubMeters("manipulation.budget.permits_held", "manipulation.budget.waiters",
                "manipulation.budget.releases", "manipulation.budget.acquire_wait");
        var budget = new InflightBudget(10);
        var first = await(budget.acquire(4));
        var second = await(budget.acquire(6));
        var waiting = budget.acquire(6);

        assertThat(gaugeValue("manipulation.budget.permits_held")).isEqualTo(10.0);
        assertThat(gaugeValue("manipulation.budget.waiters")).isEqualTo(1.0);

        // freeing only 4 bytes is not enough to grant the 6-byte waiter
        first.close();
        assertThat(gaugeValue("manipulation.budget.waiters")).isEqualTo(1.0);

        // freeing the rest grants it from the release path
        second.close();
        assertThat(gaugeValue("manipulation.budget.waiters")).isZero();
        assertThat(Metrics.globalRegistry.get("manipulation.budget.releases").counter().count()).isGreaterThanOrEqualTo(2.0);
        assertThat(Metrics.globalRegistry.get("manipulation.budget.acquire_wait").timer().count()).isEqualTo(1);

        await(waiting).close();
    }

    private static void scrubMeters(String... names) {
        for (var meter : Metrics.globalRegistry.getMeters()) {
            for (String name : names) {
                if (meter.getId().getName().equals(name)) {
                    Metrics.globalRegistry.remove(meter);
                }
            }
        }
    }

    private static double gaugeValue(String name) {
        var gauge = Metrics.globalRegistry.find(name).gauge();
        if (gauge == null) {
            return -1.0;
        }
        return gauge.value();
    }

    private static BudgetPermit await(CompletionStage<BudgetPermit> stage) {
        return stage.toCompletableFuture().join();
    }
}
