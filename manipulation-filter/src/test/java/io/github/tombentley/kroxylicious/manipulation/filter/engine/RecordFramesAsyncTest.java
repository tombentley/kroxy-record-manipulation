/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the asynchronous, bounded-window terminals of {@link RecordFrames}, focused on the driver's
 * concerns: output is byte-identical to keeping everything; batches are emitted in order
 * even when transforms complete out of order; the window {@code W} bounds concurrency across batch boundaries
 * and within a batch larger than the window; a slow head batch caps read-ahead and blocks emission;
 * the warm/{@code keep()} path streams through without holding a window slot; and any failure fails the whole
 * stage (fail-only).
 *
 * <p>The harness is deterministic: a same-thread executor runs marshalled completions inline, and a
 * controllable transform hands back futures the test completes explicitly — no real threads, no sleeps.</p>
 */
class RecordFramesAsyncTest {

    private static final Executor DIRECT = Runnable::run;

    static Stream<Compression> compressions() {
        return Stream.of(
                Compression.NONE,
                Compression.gzip().build(),
                Compression.snappy().build(),
                Compression.lz4().build(),
                Compression.zstd().build());
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void asyncValueEditIsByteIdenticalToSyncPath(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(5L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));
        MemoryRecords expected = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))));

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))),
                newBuffer(), options(4));

        // Then
        MemoryRecords actual = completed(stage);
        assertThat(bytes(actual)).isEqualTo(bytes(expected));
        assertAllValid(actual);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void asyncFetchDropIsByteIdenticalToSyncPath(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));
        MemoryRecords expected = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.drop() : RecordEdit.keep()));

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.drop() : RecordEdit.keep()),
                newBuffer(), options(4));

        // Then
        MemoryRecords actual = completed(stage);
        assertThat(bytes(actual)).isEqualTo(bytes(expected));
        assertAllValid(actual);
    }

    @Test
    void foreignStageFlowsThroughTheDriverPreservingOrder() {
        // Given: a transform whose stages are not future-backed, completed out of order
        MemoryRecords input = singleRecordBatches(4);
        ControllableTransform transform = new ControllableTransform(true);

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(10));
        transform.complete("v2", RecordEdit.keep());
        transform.complete("v0", RecordEdit.keep());
        transform.complete("v3", RecordEdit.keep());
        transform.complete("v1", RecordEdit.keep());

        // Then: completion observed, ordering preserved, no exception
        MemoryRecords actual = completed(stage);
        assertThat(records(actual)).extracting(Record::offset).containsExactly(0L, 1L, 2L, 3L);
        assertAllValid(actual);
    }

    @Test
    void alreadyCompletedForeignStageFlowsInline() {
        // Given: a foreign stage that is already complete when the driver probes it
        MemoryRecords input = singleRecordBatches(3);

        // When
        MemoryRecords actual = completed(RecordFrames.of(input).applyAsync(
                (batch, record) -> {
                    UnbackedFuture stage = new UnbackedFuture();
                    stage.complete(RecordEdit.keep());
                    return stage;
                },
                newBuffer(), options(4)));

        // Then
        assertThat(bytes(actual)).isEqualTo(bytes(input));
    }

    @Test
    void foreignStageFailureFailsTheStage() {
        // Given: a foreign stage that completes exceptionally
        MemoryRecords input = singleRecordBatches(3);
        ControllableTransform transform = new ControllableTransform(true);

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4));
        transform.fail("v1", new RuntimeException("boom"));

        // Then: the failure is observed through the marshalling hop
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join()).hasRootCauseMessage("boom");
    }

    @Test
    void emitsBatchesInOrderDespiteScrambledCompletion() {
        // Given
        MemoryRecords input = singleRecordBatches(4);
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(10));
        transform.complete("v2", RecordEdit.keep());
        transform.complete("v0", RecordEdit.keep());
        transform.complete("v3", RecordEdit.keep());
        transform.complete("v1", RecordEdit.keep());

        // Then
        MemoryRecords actual = completed(stage);
        assertThat(records(actual)).extracting(Record::offset).containsExactly(0L, 1L, 2L, 3L);
        assertAllValid(actual);
    }

    @Test
    void windowBoundsConcurrentTransformsAcrossSingleRecordBatches() {
        // Given
        MemoryRecords input = singleRecordBatches(8);
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4));

        // Then
        assertThat(transform.invocations).isEqualTo(4);
        assertThat(stage.toCompletableFuture()).isNotDone();
        for (int i = 0; i < 8; i++) {
            transform.complete("v" + i, RecordEdit.keep());
        }
        MemoryRecords actual = completed(stage);
        assertThat(transform.peakOutstanding).isEqualTo(4);
        assertThat(records(actual)).extracting(Record::offset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L);
    }

    @Test
    void windowBoundsConcurrentTransformsWithinASingleOversizedBatch() {
        // Given: one batch larger than the window — the per-record issue gate must apply here too
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)),
                new SimpleRecord(103L, "k3".getBytes(UTF_8), "v3".getBytes(UTF_8)),
                new SimpleRecord(104L, "k4".getBytes(UTF_8), "v4".getBytes(UTF_8)),
                new SimpleRecord(105L, "k5".getBytes(UTF_8), "v5".getBytes(UTF_8)));
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(2));

        // Then
        assertThat(transform.invocations).isEqualTo(2);
        assertThat(stage.toCompletableFuture()).isNotDone();
        transform.complete("v0", RecordEdit.keep());
        assertThat(transform.invocations).isEqualTo(3);
        transform.complete("v1", RecordEdit.keep());
        assertThat(transform.invocations).isEqualTo(4);
        transform.complete("v2", RecordEdit.keep());
        transform.complete("v3", RecordEdit.keep());
        transform.complete("v4", RecordEdit.keep());
        transform.complete("v5", RecordEdit.keep());
        MemoryRecords actual = completed(stage);
        assertThat(transform.invocations).isEqualTo(6);
        assertThat(transform.peakOutstanding).isEqualTo(2);
        assertThat(records(actual)).extracting(Record::offset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        assertAllValid(actual);
    }

    @Test
    void batchOrdinalsAreVisibleToTheTransform() {
        // Given
        MutableRecordBatch controlBatch = RecordTestUtils.abortTransactionControlBatch(0);
        MemoryRecords control = RecordTestUtils.memoryRecords(controlBatch);
        MemoryRecords data1 = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)));
        MemoryRecords data2 = MemoryRecords.withRecords(1L, Compression.NONE,
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));
        MemoryRecords input = concat(concat(control, data1), data2);
        List<Integer> observed = new ArrayList<>();

        // When
        MemoryRecords actual = completed(RecordFrames.of(input).applyAsync(
                (batch, record) -> {
                    observed.add(batch.batchOrdinal());
                    return CompletableFuture.completedFuture(RecordEdit.keep());
                },
                newBuffer(), options(4)));

        // Then
        assertThat(observed).containsExactly(0, 1);
    }

    @Test
    void pendingHeadCapsReadAheadAndBlocksEmission() {
        // Given
        MemoryRecords input = singleRecordBatches(6);
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(3));
        transform.complete("v1", RecordEdit.keep());
        transform.complete("v2", RecordEdit.keep());

        // Then
        assertThat(transform.invocations).isEqualTo(3);
        assertThat(stage.toCompletableFuture()).isNotDone();
        transform.complete("v0", RecordEdit.keep());
        transform.complete("v3", RecordEdit.keep());
        transform.complete("v4", RecordEdit.keep());
        transform.complete("v5", RecordEdit.keep());
        MemoryRecords actual = completed(stage);
        assertThat(records(actual)).extracting(Record::offset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void warmKeepStreamsThroughWithWindowSmallerThanBatch(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(1L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(2L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(3L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()), newBuffer(), options(1));

        // Then
        MemoryRecords actual = completed(stage);
        assertThat(bytes(actual)).isEqualTo(bytes(input));
    }

    @Test
    void recordFailureFailsTheStage() {
        // Given
        MemoryRecords input = singleRecordBatches(3);
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4));
        transform.fail("v1", new RuntimeException("boom"));

        // Then
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join()).hasRootCauseMessage("boom");
    }

    @Test
    void synchronouslyThrowingTransformFailsTheStage() {
        // Given
        MemoryRecords input = singleRecordBatches(2);

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> {
                    throw new IllegalStateException("sync boom");
                }, newBuffer(), options(4));

        // Then
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join()).hasRootCauseMessage("sync boom");
    }

    @Test
    void lateCompletionsAfterAFailureAreIgnored() {
        // Given: one record fails while its neighbours are still pending
        MemoryRecords input = singleRecordBatches(3);
        ControllableTransform transform = new ControllableTransform();

        // When: v1 fails; v0 and v2 complete afterwards (as slow lookups would)
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4));
        transform.fail("v1", new RuntimeException("boom"));
        transform.complete("v0", RecordEdit.keep());
        transform.complete("v2", RecordEdit.keep());

        // Then: the late completions are no-ops; the failure stands
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join()).hasRootCauseMessage("boom");
    }

    @Test
    void transformCompletingWithNullEditFailsClosed() {
        // Given: a transform that completes its stage with no edit at all
        MemoryRecords input = singleRecordBatches(2);
        ControllableTransform transform = new ControllableTransform();

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4));
        transform.complete("v0", null);

        // Then: the stage fails closed with attribution, not an NPE from the encoder
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join())
                .satisfies(e -> assertThat(deepestCause(e).getMessage())
                        .contains("null edit")
                        .contains("offset 0"));
    }

    @Test
    void transformReturningNullStageFailsClosed() {
        // Given: a transform that returns no stage at all (a plugin bug)
        MemoryRecords input = singleRecordBatches(2);
        RecordEditor broken = (batch, record) -> null;

        // When
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(broken, newBuffer(), options(4));

        // Then
        assertThat(stage.toCompletableFuture()).isCompletedExceptionally();
        assertThatThrownBy(() -> stage.toCompletableFuture().join())
                .satisfies(e -> assertThat(deepestCause(e).getMessage())
                        .contains("null stage")
                        .contains("offset 0"));
    }

    // --- harness ---

    /**
     * A {@link RecordEditor} that hands back a pending future per record (keyed by the
     * record's value), which the test completes explicitly. Tracks how many transforms have been invoked and
     * the peak number outstanding (invoked minus completed) to assert the window bound.
     */
    private static final class ControllableTransform implements RecordEditor {

        private final Map<String, CompletableFuture<RecordEdit>> byValue = new LinkedHashMap<>();
        private final boolean foreign;
        private int invocations;
        private int completedCount;
        private int peakOutstanding;

        private ControllableTransform() {
            this(false);
        }

        private ControllableTransform(boolean foreign) {
            this.foreign = foreign;
        }

        @Override
        public CompletionStage<RecordEdit> transform(BatchView batch, RecordView record) {
            invocations++;
            peakOutstanding = Math.max(peakOutstanding, invocations - completedCount);
            CompletableFuture<RecordEdit> future = foreign ? new UnbackedFuture() : new CompletableFuture<>();
            byValue.put(str(record.value()), future);
            return future;
        }

        void complete(String value, RecordEdit edit) {
            // Count the completion before firing it: completing a future can synchronously drive the next
            // admission, and the outstanding count must reflect that this one is no longer in flight.
            completedCount++;
            future(value).complete(edit);
        }

        void fail(String value, Throwable error) {
            completedCount++;
            future(value).completeExceptionally(error);
        }

        private CompletableFuture<RecordEdit> future(String value) {
            CompletableFuture<RecordEdit> future = byValue.get(value);
            assertThat(future).as("no pending transform for value %s", value).isNotNull();
            return future;
        }
    }

    /**
     * A {@code CompletableFuture} whose {@code toCompletableFuture()} throws, as a
     * {@link CompletionStage} is permitted to do — the driver must not rely on stages being future-backed.
     * Everything else behaves exactly like a {@code CompletableFuture}.
     */
    private static final class UnbackedFuture extends CompletableFuture<RecordEdit> {

        @Override
        public CompletableFuture<RecordEdit> toCompletableFuture() {
            throw new UnsupportedOperationException("this stage is not backed by a CompletableFuture");
        }
    }

    // --- helpers ---

    private static MemoryRecords apply(MemoryRecords input, RecordEditor transform) {
        return completed(RecordFrames.of(input).applyAsync(transform, newBuffer(), options(4)));
    }

    private static TransformOptions options(int windowSize) {
        return TransformOptions.builder().windowSize(windowSize).executor(DIRECT).build();
    }

    private static ByteBufferOutputStream newBuffer() {
        return new ByteBufferOutputStream(1024);
    }

    private static ByteBuffer bb(String s) {
        return ByteBuffer.wrap(s.getBytes(UTF_8));
    }

    private static String str(ByteBuffer buffer) {
        return StandardCharsets.UTF_8.decode(buffer.duplicate()).toString();
    }

    private static MemoryRecords completed(CompletionStage<MemoryRecords> stage) {
        CompletableFuture<MemoryRecords> future = stage.toCompletableFuture();
        assertThat(future).isCompleted();
        return future.join();
    }

    private static byte[] bytes(MemoryRecords records) {
        ByteBuffer buffer = records.buffer().duplicate();
        byte[] out = new byte[buffer.remaining()];
        buffer.get(out);
        return out;
    }

    private static List<Record> records(MemoryRecords records) {
        List<Record> out = new ArrayList<>();
        for (MutableRecordBatch batch : records.batches()) {
            for (Record record : batch) {
                out.add(record);
            }
        }
        return out;
    }

    private static void assertAllValid(MemoryRecords records) {
        for (MutableRecordBatch batch : records.batches()) {
            assertThat(batch.isValid()).isTrue();
        }
    }

    /** The deepest non-null cause of the throwable — the engine wraps failures in a stage and may nest them. */
    private static Throwable deepestCause(Throwable t) {
        Throwable current = t;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    /** {@code n} single-record batches, base offsets {@code 0..n-1}, values {@code v0..v(n-1)}. */
    private static MemoryRecords singleRecordBatches(int n) {
        MemoryRecords acc = null;
        for (int i = 0; i < n; i++) {
            MemoryRecords batch = MemoryRecords.withRecords(i, Compression.NONE,
                    new SimpleRecord(100L + i, ("k" + i).getBytes(UTF_8), ("v" + i).getBytes(UTF_8)));
            acc = acc == null ? batch : concat(acc, batch);
        }
        return acc;
    }

    private static MemoryRecords concat(MemoryRecords first, MemoryRecords second) {
        ByteBuffer a = first.buffer();
        ByteBuffer b = second.buffer();
        ByteBuffer out = ByteBuffer.allocate(a.remaining() + b.remaining());
        out.put(a.duplicate());
        out.put(b.duplicate());
        out.flip();
        return MemoryRecords.readableRecords(out);
    }
}
