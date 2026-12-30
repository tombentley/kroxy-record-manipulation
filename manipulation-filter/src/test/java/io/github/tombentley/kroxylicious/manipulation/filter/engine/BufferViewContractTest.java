/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contract tests for the buffer views the package hands out: every view is an independent read-only view
 * positioned at 0, and position and content survive any repositioning a caller does to its own copy. Covers the
 * review repro where a step that reads a header with a relative {@code get()} blanks the value written to the
 * wire.
 */
class BufferViewContractTest {

    private static final Executor DIRECT = Runnable::run;

    @Test
    void headerReadWithRelativeGetIsWrittenIntactOnTheWire() {
        // Given a record whose header is consumed with a relative get by a step that then applies an edit
        MemoryRecords input = MemoryRecords.withRecords(5L, Compression.NONE,
                new SimpleRecord(1000L, "key".getBytes(UTF_8), "value".getBytes(UTF_8),
                        new Header[]{ new RecordHeader("trace", "abc123".getBytes(UTF_8)) }));

        // When the step drains the header view (moving its position) and edits the value
        MemoryRecords output = apply(input,
                (batch, record) -> {
                    ByteBuffer header = record.headers().get(0).value();
                    assertThat(header).isNotNull();
                    while (header.hasRemaining()) {
                        header.get(); // relative get: moves the position of the returned view
                    }
                    return CompletableFuture.completedFuture(RecordEdit.value(bb("edited")));
                },
                newBuffer());

        // Then the header value on the wire is intact — the encoder saw an independent view, not the drained one
        List<Record> out = records(output);
        assertThat(out).hasSize(1);
        Header trace = out.get(0).headers()[0];
        assertThat(trace.key()).isEqualTo("trace");
        assertThat(new String(trace.value(), UTF_8)).isEqualTo("abc123");
    }

    @Test
    void writesThroughReturnedBuffersFail() {
        RecordView view = originalView();

        assertThatThrownBy(() -> view.key().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);
        assertThatThrownBy(() -> view.value().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);
        assertThatThrownBy(() -> view.headers().get(0).value().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);

        ResolvedRecord resolved = RecordEdit.keep().resolve(view);
        assertThatThrownBy(() -> resolved.key().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);
        assertThatThrownBy(() -> resolved.value().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);

        // A HeaderView built over a writable buffer is wrapped read-only at construction
        HeaderView direct = new HeaderView("h", ByteBuffer.wrap("x".getBytes(UTF_8)));
        assertThatThrownBy(() -> direct.value().put((byte) 0)).isInstanceOf(ReadOnlyBufferException.class);

        // Content-modifying calls other than put throw as well
        assertThatThrownBy(() -> resolved.value().compact()).isInstanceOf(ReadOnlyBufferException.class);
    }

    @Test
    void eachCallReturnsAnIndependentViewAtPositionZero() {
        RecordView view = originalView();

        ByteBuffer value = view.value();
        value.position(value.limit()); // drain the caller's view
        assertThat(view.value().position()).isZero();
        assertThat(view.value().remaining()).isEqualTo(5); // "value"

        ByteBuffer key = view.key();
        key.position(key.limit());
        assertThat(view.key().position()).isZero();
        assertThat(view.key().remaining()).isEqualTo(3); // "key"

        ByteBuffer header = view.headers().get(0).value();
        header.position(header.limit());
        assertThat(view.headers().get(0).value().position()).isZero();
        assertThat(view.headers().get(0).value().remaining()).isEqualTo("abc123".length());

        ResolvedRecord resolved = RecordEdit.keep().resolve(view);
        resolved.value().position(1);
        assertThat(resolved.value().position()).isZero();
        resolved.key().limit(0);
        assertThat(resolved.key().remaining()).isEqualTo(3);
        assertThat(resolved.value().remaining()).isEqualTo(5);
    }

    @Test
    void resolvedViewsAreIndependentOfTheConstructorsCallersBuffers() {
        // Given a caller buffer repositioned and partially drained before it reaches the constructor
        ByteBuffer backing = ByteBuffer.wrap("hello".getBytes(UTF_8));
        ByteBuffer drained = backing.slice();
        drained.position(2).limit(5);

        ResolvedRecord resolved = new ResolvedRecord(drained, null, List.of(), 0L);

        // Then the stored view is canonical: position 0, limit = the input's remaining
        assertThat(resolved.key().position()).isZero();
        assertThat(resolved.key().remaining()).isEqualTo(3);
        drained.clear();
        assertThat(resolved.key().position()).isZero();
        assertThat(StandardCharsets.UTF_8.decode(resolved.key()).toString()).isEqualTo("llo");
    }

    // --- helpers ---

    private static RecordView originalView() {
        MemoryRecords input = MemoryRecords.withRecords(5L, Compression.NONE,
                new SimpleRecord(1000L, "key".getBytes(UTF_8), "value".getBytes(UTF_8),
                        new Header[]{ new RecordHeader("trace", "abc123".getBytes(UTF_8)) }));
        return views(input).get(0);
    }

    private static List<RecordView> views(MemoryRecords input) {
        List<RecordView> views = new ArrayList<>();
        for (BatchView batch : RecordFrames.of(input).batches()) {
            for (RecordView view : batch.records()) {
                views.add(view);
            }
        }
        return views;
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

    private static MemoryRecords apply(MemoryRecords input, RecordEditor transform, ByteBufferOutputStream out) {
        return RecordFrames.of(input)
                .applyAsync(BatchTransform.keep(), transform, out, TransformOptions.builder()
                        .windowSize(4)
                        .executor(DIRECT)
                        .build())
                .toCompletableFuture()
                .join();
    }

    private static ByteBufferOutputStream newBuffer() {
        return new ByteBufferOutputStream(1024);
    }

    private static ByteBuffer bb(String s) {
        return ByteBuffer.wrap(s.getBytes(UTF_8));
    }
}
