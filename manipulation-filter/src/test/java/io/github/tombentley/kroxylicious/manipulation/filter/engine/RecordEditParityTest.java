/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderEdits.WhenAbsent;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Parity tests for {@link RecordEdit#resolve(RecordView)}: for every compression codec and every edit kind,
 * the batch the encoder writes carries exactly the key, value, headers and (absent a batch timestamp
 * transform) timestamp that {@code resolve()} reports. This is the engine's load-bearing invariant: what a
 * caller observes via {@code resolve()} is byte-identical to what the proxy writes.
 *
 * <p>The batch-level timestamp axis ({@link BatchEdit}) is deliberately invisible to {@code resolve()}; the
 * interplay tests at the bottom pin how the two axes interact instead.</p>
 */
class RecordEditParityTest {

    private static final Executor DIRECT = Runnable::run;

    static Stream<Compression> compressions() {
        return Stream.of(
                Compression.NONE,
                Compression.gzip().build(),
                Compression.snappy().build(),
                Compression.lz4().build(),
                Compression.zstd().build());
    }

    static Stream<Arguments> compressionAndEditKinds() {
        record EditKind(String name, Function<RecordView, RecordEdit> edit) {}
        List<EditKind> kinds = List.of(
                new EditKind("keep", r -> RecordEdit.keep()),
                new EditKind("valueEdit", r -> RecordEdit.value(bb("V:" + str(r.value())))),
                new EditKind("keyEdit", r -> RecordEdit.builder().key(bb("K:" + str(r.key()))).build()),
                new EditKind("clearKey", r -> RecordEdit.builder().clearKey().build()),
                new EditKind("clearValue", r -> RecordEdit.builder().clearValue().build()),
                new EditKind("headerPatch", r -> RecordEdit.builder()
                        .headers(h -> h.removeFirst("dup")
                                .replaceLast("x", bytes("X"), WhenAbsent.NOOP)
                                .addLast("injected", bytes("yes")))
                        .build()),
                new EditKind("headerReplaceAll", r -> RecordEdit.builder()
                        .setHeaders(List.of(viewHeader("only", "value")))
                        .build()),
                new EditKind("mixed", r -> RecordEdit.builder()
                        .key(bb("MK")).value(bb("MV"))
                        .headers(h -> h.addLast("mixed", bytes("1")))
                        .build()),
                new EditKind("dropMiddle", r -> r.offset() == 6L ? RecordEdit.drop() : RecordEdit.keep()));
        return compressions().flatMap(c -> kinds.stream().map(k -> Arguments.of(c, k.name(), k.edit())));
    }

    @ParameterizedTest(name = "{0} × {1}")
    @MethodSource("compressionAndEditKinds")
    void encoderWritesExactlyTheResolvedRecord(Compression compression, String kind,
                                               Function<RecordView, RecordEdit> editFn) {
        // Given
        MemoryRecords input = threeRecords(compression);
        List<Expected> expected = expectations(input, editFn);

        // When
        MemoryRecords output = apply(input, BatchTransform.keep(),
                (batch, record) -> CompletableFuture.completedFuture(editFn.apply(record)), newBuffer());

        // Then
        List<Record> out = records(output);
        List<Expected> survivors = expected.stream().filter(e -> !e.dropped()).toList();
        assertThat(out).as("surviving records for edit kind %s", kind).hasSize(survivors.size());
        for (int i = 0; i < out.size(); i++) {
            Record record = out.get(i);
            Expected e = survivors.get(i);
            assertAll("record " + i,
                    () -> assertThat(record.offset()).isEqualTo(e.offset()),
                    () -> assertThat(record.timestamp()).isEqualTo(e.timestamp()),
                    () -> assertThat(bytes(record.key())).isEqualTo(e.key()),
                    () -> assertThat(bytes(record.value())).isEqualTo(e.value()),
                    () -> assertHeadersEqual(record.headers(), e.headers()));
        }
        assertAllValid(output);
    }

    // --- batch timestamp axis × record axis interplay ---

    @ParameterizedTest
    @MethodSource("compressions")
    void shiftWithValueEditPreservesTimestampDeltas(Compression compression) {
        // Given an edit that forces block reassembly, a SHIFT must still behave like a pure base-timestamp move
        MemoryRecords input = threeRecords(compression);
        List<Expected> expected = expectations(input,
                r -> RecordEdit.value(bb("V:" + str(r.value()))));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(5000L).build(),
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).extracting(Record::timestamp).containsExactly(6000L, 6004L, 6007L);
        for (int i = 0; i < out.size(); i++) {
            Record record = out.get(i);
            Expected e = expected.get(i);
            assertAll("record " + i,
                    () -> assertThat(bytes(record.key())).isEqualTo(e.key()),
                    () -> assertThat(bytes(record.value())).isEqualTo(e.value()),
                    () -> assertHeadersEqual(record.headers(), e.headers()));
        }
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void setTimestampsForcesReassemblyAndCollapsesDeltas(Compression compression) {
        // Given no record edits at all: a SET cannot use the header-only (SHIFT) fast path, so every record is
        // re-encoded with a zero delta
        MemoryRecords input = threeRecords(compression);

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(7777L).build(),
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).extracting(Record::timestamp).containsExactly(7777L, 7777L, 7777L);
        assertThat(out).extracting(r -> str(r.value())).containsExactly("v0", "v1", "v2");
        assertThat(out).extracting(Record::offset).containsExactly(5L, 6L, 7L);
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void setTimestampsWithValueEditAppliesSetAndEdit(Compression compression) {
        MemoryRecords input = threeRecords(compression);
        List<Expected> expected = expectations(input,
                r -> RecordEdit.value(bb("V:" + str(r.value()))));

        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(7777L).build(),
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))),
                newBuffer());

        List<Record> out = records(output);
        assertThat(out).extracting(Record::timestamp).containsExactly(7777L, 7777L, 7777L);
        for (int i = 0; i < out.size(); i++) {
            assertThat(bytes(out.get(i).value())).isEqualTo(expected.get(i).value());
        }
        assertAllValid(output);
    }

    @Test
    void resolveTimestampIsAlwaysTheOriginalEvenUnderBatchTransforms() {
        // resolve() has no view of the batch axis; the encoder applies that to the header at encode time
        RecordView view = recordViews(threeRecords(Compression.NONE)).get(0);
        assertThat(RecordEdit.value(bb("x")).resolve(view).timestamp())
                .isEqualTo(view.timestamp());
        assertThat(RecordEdit.builder().setHeaders(List.of()).build().resolve(view).timestamp())
                .isEqualTo(view.timestamp());
    }

    // --- helpers ---

    /** Three records at base offset 5 with timestamps 1000/1004/1007 and a duplicated header key. */
    private static MemoryRecords threeRecords(Compression compression) {
        return MemoryRecords.withRecords(5L, compression,
                new SimpleRecord(1000L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8), headersFor(0)),
                new SimpleRecord(1004L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8), headersFor(1)),
                new SimpleRecord(1007L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8), headersFor(2)));
    }

    private static Header[] headersFor(int i) {
        return new Header[]{
                header("dup", "d" + i + "a"),
                header("x", "x" + i),
                header("dup", "d" + i + "b") };
    }

    private record Expected(boolean dropped, long offset, long timestamp, byte[] key, byte[] value,
                            List<HeaderView> headers) {}

    private static List<Expected> expectations(MemoryRecords input, Function<RecordView, RecordEdit> editFn) {
        List<Expected> expected = new ArrayList<>();
        for (RecordView view : recordViews(input)) {
            RecordEdit edit = editFn.apply(view);
            if (edit.isDrop()) {
                expected.add(new Expected(true, view.offset(), view.timestamp(), null, null, null));
                continue;
            }
            ResolvedRecord resolved = edit.resolve(view);
            expected.add(new Expected(false, view.offset(), resolved.timestamp(),
                    bytes(resolved.key()), bytes(resolved.value()), resolved.headers()));
        }
        return expected;
    }

    private static List<RecordView> recordViews(MemoryRecords input) {
        List<RecordView> views = new ArrayList<>();
        for (BatchView batch : RecordFrames.of(input).batches()) {
            for (RecordView view : batch.records()) {
                views.add(view);
            }
        }
        return views;
    }

    private static MemoryRecords apply(MemoryRecords input, BatchTransform batchTransform,
                                       RecordEditor transform, ByteBufferOutputStream out) {
        return RecordFrames.of(input)
                .applyAsync(batchTransform, transform, out, TransformOptions.builder()
                        .windowSize(4)
                        .executor(DIRECT)
                        .build())
                .toCompletableFuture()
                .join();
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

    private static void assertHeadersEqual(Header[] actual, List<HeaderView> expected) {
        assertThat(expected).isNotNull();
        assertThat(actual).hasSameSizeAs(expected);
        for (int i = 0; i < actual.length; i++) {
            assertThat(actual[i].key()).as("header %d name", i).isEqualTo(expected.get(i).name());
            if (expected.get(i).value() == null) {
                assertThat(actual[i].value()).as("header %d value", i).isNull();
            }
            else {
                assertThat(actual[i].value()).as("header %d value", i).isEqualTo(bytes(expected.get(i).value()));
            }
        }
    }

    private static void assertAllValid(MemoryRecords records) {
        for (MutableRecordBatch batch : records.batches()) {
            assertThat(batch.isValid()).isTrue();
        }
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, bytes(value));
    }

    private static HeaderView viewHeader(String key, String value) {
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(bytes(value)).asReadOnlyBuffer());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(UTF_8);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        if (buffer == null) {
            return null;
        }
        ByteBuffer copy = buffer.duplicate();
        byte[] out = new byte[copy.remaining()];
        copy.get(out);
        return out;
    }

    private static ByteBuffer bb(String s) {
        return ByteBuffer.wrap(bytes(s));
    }

    private static String str(ByteBuffer buffer) {
        return StandardCharsets.UTF_8.decode(buffer.duplicate()).toString();
    }

    private static ByteBufferOutputStream newBuffer() {
        return new ByteBufferOutputStream(1024);
    }
}
