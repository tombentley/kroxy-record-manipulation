/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PathProgramThreadSafetyTest {

    @Test
    void compiledProgramIsSharedAcrossThreadsWithoutState() throws Exception {
        PathProgram program = PathProgram.compile("$.a[*].b..c");
        String expected = program.emit();
        List<Segment> expectedSegments = program.segments();

        int threads = 8;
        int iterationsPerThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < iterationsPerThread; i++) {
                        if (!program.emit().equals(expected)) {
                            throw new IllegalStateException("emit changed under concurrent access");
                        }
                        if (!program.segments().equals(expectedSegments)) {
                            throw new IllegalStateException("segments changed under concurrent access");
                        }
                        if (!program.predicate().accept(i)) {
                            throw new IllegalStateException("predicate changed under concurrent access");
                        }
                    }
                }
                catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
                finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        boolean finished = done.await(30, TimeUnit.SECONDS);
        pool.shutdownNow();
        assertThat(finished).isTrue();
        assertThat(failure.get()).isNull();
    }

    @Test
    void segmentsListIsUnmodifiable() {
        PathProgram program = PathProgram.compile("$.a");
        assertThat(program.segments()).isNotEmpty();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> program.segments().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
