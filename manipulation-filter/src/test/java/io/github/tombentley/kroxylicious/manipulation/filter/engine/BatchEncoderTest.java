/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.ControlRecordType;
import io.kroxylicious.kafka.common.record.internal.DefaultRecordBatch;
import io.kroxylicious.kafka.common.record.internal.EndTransactionMarker;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecordsBuilder;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.BufferSupplier;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the byte-splicing {@link BatchEncoder}, focused on the properties that distinguish it from a
 * decode-and-rebuild encoder: unedited records are copied byte-for-byte, a uniform timestamp shift is a
 * header-only rewrite, every record is dropped retains an empty batch, and the CRC is valid for batches written
 * at a non-zero output offset.
 */
class BatchEncoderTest {

    private static final Executor DIRECT = Runnable::run;

    static Stream<Compression> compressions() {
        return Stream.of(
                Compression.NONE,
                Compression.gzip().build(),
                Compression.snappy().build(),
                Compression.lz4().build(),
                Compression.zstd().build());
    }

    static Stream<Compression> transactionalCompressions() {
        // Transactional batches are the exactly-once path; cover uncompressed and the tightest codec
        return Stream.of(Compression.NONE, Compression.zstd().build());
    }

    static Stream<Arguments> compressionChanges() {
        return Stream.of(
                Arguments.of(Compression.NONE, CompressionType.GZIP),
                Arguments.of(Compression.NONE, CompressionType.SNAPPY),
                Arguments.of(Compression.NONE, CompressionType.LZ4),
                Arguments.of(Compression.gzip().build(), CompressionType.LZ4),
                Arguments.of(Compression.lz4().build(), CompressionType.GZIP),
                Arguments.of(Compression.snappy().build(), CompressionType.ZSTD),
                Arguments.of(Compression.gzip().build(), CompressionType.NONE),
                Arguments.of(Compression.zstd().build(), CompressionType.NONE));
    }

    @Test
    void uneditedRecordsAreSplicedByteForByte() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.value(bb("EDITED")) : RecordEdit.keep()),
                newBuffer());

        // Then
        List<byte[]> in = perRecordBytes(input);
        List<byte[]> out = perRecordBytes(output);
        assertThat(out).hasSize(3);
        assertThat(out.get(0)).isEqualTo(in.get(0));
        assertThat(out.get(2)).isEqualTo(in.get(2));
        assertThat(out.get(1)).isNotEqualTo(in.get(1));
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void uniformTimestampShiftLeavesRecordBlockByteIdentical(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(250L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(1000L).build(),
                keep(),
                newBuffer());

        // Then
        assertThat(recordBlockBytes(output)).isEqualTo(recordBlockBytes(input));
        List<Record> out = records(output);
        assertThat(out.get(0).timestamp()).isEqualTo(1100L);
        assertThat(out.get(1).timestamp()).isEqualTo(1250L);
        assertAllValid(output);
    }

    @Test
    void setTimestampsSetsEveryRecordTimestamp() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(250L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(777L).build(),
                keep(),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).allSatisfy(r -> assertThat(r.timestamp()).isEqualTo(777L));
        assertThat(str(out.get(0).value())).isEqualTo("v0");
        assertThat(str(out.get(1).value())).isEqualTo("v1");
        assertThat(out.get(0).offset()).isEqualTo(0L);
        assertThat(out.get(1).offset()).isEqualTo(1L);
        assertAllValid(output);
    }

    @Test
    void droppingEveryRecordRetainsEmptyBatch() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(10L, Compression.NONE,
                new SimpleRecord(1L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(2L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(3L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));
        int baseSequence = single(input).baseSequence();

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.drop()),
                newBuffer());

        // Then
        MutableRecordBatch batch = single(output);
        assertThat(batch.countOrNull()).isZero();
        assertThat(batch.baseOffset()).isEqualTo(10L);
        assertThat(batch.lastOffset()).isEqualTo(12L);
        assertThat(batch.baseSequence()).isEqualTo(baseSequence);
        assertThat(batch.isValid()).isTrue();
        assertThat(records(output)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void editsAcrossMultipleBatchesProduceValidCrcs(Compression compression) {
        // Given
        MemoryRecords input = concat(
                MemoryRecords.withRecords(0L, compression,
                        new SimpleRecord(10L, "a".getBytes(UTF_8), "a0".getBytes(UTF_8)),
                        new SimpleRecord(11L, "a".getBytes(UTF_8), "a1".getBytes(UTF_8))),
                MemoryRecords.withRecords(2L, compression,
                        new SimpleRecord(20L, "b".getBytes(UTF_8), "b0".getBytes(UTF_8)),
                        new SimpleRecord(21L, "b".getBytes(UTF_8), "b1".getBytes(UTF_8))));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))),
                newBuffer());

        // Then
        List<MutableRecordBatch> batches = new ArrayList<>();
        output.batches().forEach(batches::add);
        assertThat(batches).hasSize(2);
        assertThat(batches).allSatisfy(b -> assertThat(b.isValid()).isTrue());
        List<Record> out = records(output);
        assertThat(out).hasSize(4);
        assertThat(str(out.get(0).value())).isEqualTo("V:a0");
        assertThat(str(out.get(3).value())).isEqualTo("V:b1");
        assertThat(out.get(2).offset()).isEqualTo(2L);
        assertThat(out.get(3).offset()).isEqualTo(3L);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void valueEditRoundTripsAcrossCompressions(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(5L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("V:" + str(record.value())))),
                newBuffer());

        // Then
        assertThat(single(output).compressionType()).isEqualTo(compression.type());
        List<Record> out = records(output);
        assertThat(str(out.get(0).value())).isEqualTo("V:v0");
        assertThat(str(out.get(1).value())).isEqualTo("V:v1");
        assertThat(out.get(0).offset()).isEqualTo(5L);
        assertThat(out.get(1).offset()).isEqualTo(6L);
        assertAllValid(output);
    }

    @Test
    void deleteHorizonBatchWithTimestampShiftFailsClosed() {
        // Given a delete-horizon batch (compaction-horizon payload)
        MemoryRecords input = deleteHorizonBatch();
        assertThat(single(input).deleteHorizonMs()).isPresent();

        // When/Then: a timestamp transform would move the delete-horizon-carrying base timestamp, so it must fail closed
        assertThatThrownBy(() -> apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(1000L).build(),
                keep(),
                newBuffer()))
                .hasRootCauseMessage("timestamp transforms are not supported on delete-horizon batches");
    }

    @Test
    void deleteHorizonBatchWithoutTimestampEditEncodes() {
        // Given
        MemoryRecords input = deleteHorizonBatch();

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("EDITED"))),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).singleElement().satisfies(r -> assertThat(str(r.value())).isEqualTo("EDITED"));
        assertThat(single(output).deleteHorizonMs()).isPresent();
        assertAllValid(output);
    }

    @Test
    void legacyBatchWithNonKeepRecordEditFailsClosed() {
        // Given a magic v1 (legacy) batch
        MemoryRecords input = MemoryRecords.withRecords((byte) 1, 0L, Compression.NONE, TimestampType.CREATE_TIME,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)));
        assertThat(single(input).magic()).isEqualTo((byte) 1);

        // When/Then: edits cannot be applied to a legacy batch, so it must fail closed rather than copy verbatim and drop them
        assertThatThrownBy(() -> apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("EDITED"))),
                newBuffer()))
                .hasRootCauseMessage(
                        "cannot encode legacy record batch (magic=1) at base offset 0: the bespoke encoder only understands v2 batches, and the batch carries non-keep edits — failing closed rather than silently dropping them");
    }

    @Test
    void legacyBatchWithKeepEditsIsCopiedVerbatim() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords((byte) 1, 0L, Compression.NONE, TimestampType.CREATE_TIME,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input, keep(), newBuffer());

        // Then
        assertThat(bytes(output)).isEqualTo(bytes(input));
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void uneditedRecordsAreSplicedFromCompressedSourceByteForByte(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.value(bb("EDITED")) : RecordEdit.keep()),
                newBuffer());

        // Then: unedited records must be spliced verbatim out of the (decompressed) source block
        List<byte[]> inSlices = decompressedRecordSlices(input);
        List<byte[]> outSlices = decompressedRecordSlices(output);
        assertThat(outSlices).hasSize(3);
        assertThat(outSlices.get(0)).isEqualTo(inSlices.get(0));
        assertThat(outSlices.get(2)).isEqualTo(inSlices.get(2));
        assertThat(outSlices.get(1)).isNotEqualTo(inSlices.get(1));

        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(0L, 1L, 2L);
        assertThat(out).extracting(Record::timestamp).containsExactly(100L, 101L, 102L);
        assertThat(single(output).compressionType()).isEqualTo(compression.type());
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void shiftRecomputesNothingForKeepAndEditRecords(Compression compression) {
        // Given: unequal timestamp deltas, so a recomputed delta would be detectable
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(250L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(400L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When: SHIFT the batch and edit the middle record's value
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(1000L).build(),
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.value(bb("EDITED")) : RecordEdit.keep()),
                newBuffer());

        // Then: every record shifts by exactly 1000, deltas undisturbed, edit applied
        List<Record> out = records(output);
        assertThat(out).extracting(Record::timestamp).containsExactly(1100L, 1250L, 1400L);
        assertThat(str(out.get(0).value())).isEqualTo("v0");
        assertThat(str(out.get(1).value())).isEqualTo("EDITED");
        assertThat(single(output).compressionType()).isEqualTo(compression.type());
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void dropFromCompressedSourcePreservesSurvivors(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(10L, compression,
                new SimpleRecord(1L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(2L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(3L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 11L ? RecordEdit.drop() : RecordEdit.keep()),
                newBuffer());

        // Then
        MutableRecordBatch batch = single(output);
        assertThat(batch.lastOffset()).isEqualTo(12L);
        assertThat(batch.compressionType()).isEqualTo(compression.type());
        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(10L, 12L);
        assertThat(out).extracting(r -> str(r.value())).containsExactly("v0", "v2");
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void droppingEveryRecordFromCompressedSourceRetainsEmptyBatch(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(10L, compression,
                new SimpleRecord(1L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(2L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));
        int baseSequence = single(input).baseSequence();

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.drop()),
                newBuffer());

        // Then: the retained empty batch carries no payload, so it is written with compression NONE
        // (writeEmptyHeader semantics — there is nothing left to compress)
        MutableRecordBatch batch = single(output);
        assertThat(batch.countOrNull()).isZero();
        assertThat(batch.baseOffset()).isEqualTo(10L);
        assertThat(batch.lastOffset()).isEqualTo(11L);
        assertThat(batch.baseSequence()).isEqualTo(baseSequence);
        assertThat(batch.compressionType()).isEqualTo(CompressionType.NONE);
        assertThat(batch.isValid()).isTrue();
        assertThat(records(output)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("compressionChanges")
    void compressionChangeRoundTripsAcrossCodecs(Compression source, CompressionType target) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(5L, source,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().compression(target).build(),
                keep(),
                newBuffer());

        // Then
        assertThat(single(output).compressionType()).isEqualTo(target);
        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(5L, 6L);
        assertThat(out).extracting(r -> str(r.value())).containsExactly("v0", "v1");
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("transactionalCompressions")
    void transactionalBatchSurvivesReencode(Compression compression) {
        // Given a transactional batch owned by producer 42
        MemoryRecords input = transactionalBatch(compression);
        assertThat(single(input).isTransactional()).isTrue();

        // When a record edit forces re-encoding
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 100L ? RecordEdit.value(bb("EDITED")) : RecordEdit.keep()),
                newBuffer());

        // Then the producer's exactly-once state is preserved verbatim
        MutableRecordBatch batch = single(output);
        assertThat(batch.isTransactional()).isTrue();
        assertThat(batch.producerId()).isEqualTo(42L);
        assertThat(batch.producerEpoch()).isEqualTo((short) 7);
        assertThat(batch.baseSequence()).isEqualTo(99);
        assertThat(batch.partitionLeaderEpoch()).isEqualTo(3);
        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(100L, 101L);
        assertThat(str(out.get(0).value())).isEqualTo("EDITED");
        assertAllValid(output);
    }

    @Test
    void transactionalBatchRetainsProducerStateWhenAllRecordsDropped() {
        // Given a transactional batch owned by producer 42
        MemoryRecords input = transactionalBatch(Compression.NONE);

        // When every record is dropped
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.drop()),
                newBuffer());

        // Then the retained empty batch still carries the producer's exactly-once state
        MutableRecordBatch batch = single(output);
        assertThat(batch.countOrNull()).isZero();
        assertThat(batch.baseOffset()).isEqualTo(100L);
        assertThat(batch.lastOffset()).isEqualTo(101L);
        assertThat(batch.baseSequence()).isEqualTo(99);
        assertThat(batch.producerId()).isEqualTo(42L);
        assertThat(batch.producerEpoch()).isEqualTo((short) 7);
        assertThat(batch.isTransactional()).isTrue();
        assertThat(batch.isValid()).isTrue();
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void setTimestampsCollapsesDeltasAcrossCompressions(Compression compression) {
        // Given unequal timestamp deltas
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(250L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(777L).build(),
                keep(),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).extracting(Record::timestamp).containsExactly(777L, 777L);
        assertThat(single(output).maxTimestamp()).isEqualTo(777L);
        assertThat(single(output).compressionType()).isEqualTo(compression.type());
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void setTimestampsComposesWithMemberEditAndDrop(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(200L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(300L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When: SET the batch, edit record 1's value and drop record 2
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(777L).build(),
                (batch, record) -> CompletableFuture.completedFuture(switch ((int) record.offset()) {
                    case 1 -> RecordEdit.value(bb("EDITED"));
                    case 2 -> RecordEdit.drop();
                    default -> RecordEdit.keep();
                }),
                newBuffer());

        // Then: the SET collapses surviving timestamps; the drop is honoured; the edit is applied
        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(0L, 1L);
        assertThat(out).extracting(Record::timestamp).containsExactly(777L, 777L);
        assertThat(out).extracting(r -> str(r.value())).containsExactly("v0", "EDITED");
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void shiftWithDropUnderCompression(Compression compression) {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(200L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(300L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(1000L).build(),
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.drop() : RecordEdit.keep()),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).extracting(Record::offset).containsExactly(0L, 2L);
        assertThat(out).extracting(Record::timestamp).containsExactly(1100L, 1300L);
        assertAllValid(output);
    }

    @Test
    void tombstonesAndNullKeysSurviveSpliceAndReencode() {
        // Given: a tombstone, an edit target and a keyless record
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), null),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, null, "v2".getBytes(UTF_8)));

        // When the middle record is edited (forcing block reassembly)
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        record.offset() == 1L ? RecordEdit.value(bb("EDITED")) : RecordEdit.keep()),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out).hasSize(3);
        assertThat(out.get(0).hasValue()).isFalse();
        assertThat(out.get(0).value()).isNull();
        assertThat(out.get(0).offset()).isZero();
        assertThat(str(out.get(1).value())).isEqualTo("EDITED");
        assertThat(out.get(2).hasKey()).isFalse();
        assertThat(out.get(2).key()).isNull();
        assertAllValid(output);
    }

    @Test
    void clearValueAndClearKeyEditsMaterializeNulls() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)),
                new SimpleRecord(102L, "k2".getBytes(UTF_8), "v2".getBytes(UTF_8)));

        // When: record 0 becomes a tombstone, record 1 loses its key
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(
                        switch ((int) record.offset()) {
                            case 0 -> RecordEdit.builder().clearValue().build();
                            case 1 -> RecordEdit.builder().clearKey().build();
                            default -> RecordEdit.keep();
                        }),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out.get(0).hasValue()).isFalse();
        assertThat(str(out.get(0).key())).isEqualTo("k0");
        assertThat(out.get(1).hasKey()).isFalse();
        assertThat(str(out.get(1).value())).isEqualTo("v1");
        assertThat(str(out.get(2).value())).isEqualTo("v2");
        assertAllValid(output);
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void headerEditsDecodeCorrectlyAcrossCompressions(Compression compression) {
        // Given: duplicate header keys, as a real producer might write
        Header[] headers = { header("a", "1"), header("b", "2"), header("a", "3") };
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8), headers),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8), headers));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.builder()
                        .headers(h -> h.removeAll("a").addLast("z", "9".getBytes(UTF_8)))
                        .build()),
                newBuffer());

        // Then: both records carry [b, z], duplicate "a"s gone, order preserved
        List<Record> out = records(output);
        assertThat(out).allSatisfy(r -> {
            assertThat(r.headers()).extracting(Header::key).containsExactly("b", "z");
            assertThat(new String(r.headers()[1].value(), UTF_8)).isEqualTo("9");
        });
        assertThat(single(output).compressionType()).isEqualTo(compression.type());
        assertAllValid(output);
    }

    @Test
    void headerEditComposesWithSetTimestamps() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8),
                        new Header[]{ header("a", "1") }));

        // When: SET forces the block-reassembly path; the header must survive re-encoding
        MemoryRecords output = apply(input,
                batch -> BatchEdit.builder().setTimestamps(777L).build(),
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.builder()
                        .headers(h -> h.addLast("b", "2".getBytes(UTF_8)))
                        .build()),
                newBuffer());

        // Then
        List<Record> out = records(output);
        assertThat(out.get(0).timestamp()).isEqualTo(777L);
        assertThat(out.get(0).headers()).extracting(Header::key).containsExactly("a", "b");
        assertAllValid(output);
    }

    @Test
    void wholesaleHeaderReplacementGoesThroughEncoder() {
        // Given
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8),
                        new Header[]{ header("a", "1"), header("b", "2") }));

        // When
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.builder()
                        .setHeaders(List.of(viewHeader("only", "one")))
                        .build()),
                newBuffer());

        // Then
        assertThat(records(output).get(0).headers())
                .extracting(Header::key).containsExactly("only");
        assertAllValid(output);
    }

    @Test
    void logAppendTimeSurvivesReencodeAndHeaderOnlyShift() {
        // Given a LOG_APPEND_TIME batch
        MemoryRecords input = logAppendTimeBatch();
        assertThat(single(input).timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);

        // When a record edit forces re-encoding
        MemoryRecords reencoded = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("EDITED"))),
                newBuffer());

        // Then the timestamp type is preserved
        assertThat(single(reencoded).timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
        assertAllValid(reencoded);

        // And when a header-only SHIFT rewrite happens, the timestamp type is preserved there too
        MemoryRecords shifted = apply(input,
                batch -> BatchEdit.builder().shiftTimestamps(1000L).build(),
                keep(),
                newBuffer());

        assertThat(single(shifted).timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
        assertThat(records(shifted).get(0).timestamp()).isEqualTo(5000L + 1000L);
        assertAllValid(shifted);
    }

    @Test
    void deleteHorizonSetTimestampsFailsClosed() {
        // Given a delete-horizon batch (compaction-horizon payload)
        MemoryRecords input = deleteHorizonBatch();

        // When/Then: SET is a timestamp edit too, so it must fail closed just like SHIFT
        assertThatThrownBy(() -> apply(input,
                batch -> BatchEdit.builder().setTimestamps(777L).build(),
                keep(),
                newBuffer()))
                .satisfies(e -> assertThat(rootCause(e).getMessage())
                        .contains("timestamp transforms are not supported on delete-horizon batches"));
    }

    @Test
    void legacyBatchWithNonKeepBatchEditFailsClosed() {
        // Given a magic v1 (legacy) batch with otherwise-keep records
        MemoryRecords input = MemoryRecords.withRecords((byte) 1, 0L, Compression.NONE, TimestampType.CREATE_TIME,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)));

        // When/Then: a non-keep batch edit must fail closed rather than copy verbatim and drop it
        assertThatThrownBy(() -> apply(input,
                batch -> BatchEdit.builder().compression(CompressionType.ZSTD).build(),
                keep(),
                newBuffer()))
                .satisfies(e -> assertThat(rootCause(e).getMessage())
                        .contains("cannot encode legacy record batch")
                        .contains("magic=1"));
    }

    @Test
    void commitTransactionControlBatchIsCopiedThroughVerbatim() {
        // Given a commit end-transaction marker
        MutableRecordBatch controlBatch = commitTransactionControlBatch(0);
        MemoryRecords input = RecordTestUtils.memoryRecords(controlBatch);

        // When a transform would otherwise edit records
        MemoryRecords output = apply(input,
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.value(bb("should-not-be-applied"))),
                newBuffer());

        // Then the control batch is byte-identical and carries the commit marker
        assertThat(bytes(output)).isEqualTo(bytes(input));
        assertThat(single(output).isControlBatch()).isTrue();
    }

    // --- helpers ---

    private static RecordEditor keep() {
        return (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep());
    }

    private static MemoryRecords apply(MemoryRecords input, RecordEditor transform, ByteBufferOutputStream out) {
        return apply(input, BatchTransform.keep(), transform, out);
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

    /** A transactional data batch owned by producer 42 at base offset 100 (SNAPPY/NONE only in tests). */
    private static MemoryRecords transactionalBatch(Compression compression) {
        ByteBufferOutputStream bufferStream = new ByteBufferOutputStream(1024);
        try (MemoryRecordsBuilder builder = new MemoryRecordsBuilder(bufferStream, RecordBatch.MAGIC_VALUE_V2,
                compression, TimestampType.CREATE_TIME, 100L, 1000L, 42L, (short) 7, 99,
                true, false, 3, 1024, RecordBatch.NO_TIMESTAMP)) {
            builder.append(1000L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8));
            builder.append(1001L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8));
            return builder.build();
        }
    }

    /** A LOG_APPEND_TIME batch whose records all carry the log-append time 5000. */
    private static MemoryRecords logAppendTimeBatch() {
        ByteBufferOutputStream bufferStream = new ByteBufferOutputStream(1024);
        try (MemoryRecordsBuilder builder = new MemoryRecordsBuilder(bufferStream, RecordBatch.MAGIC_VALUE_V2,
                Compression.NONE, TimestampType.LOG_APPEND_TIME, 0L, 5000L, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, 1024, RecordBatch.NO_TIMESTAMP)) {
            builder.append(0L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8));
            return builder.build();
        }
    }

    /** A commit end-transaction marker control batch, mirroring {@code RecordTestUtils.abortTransactionControlBatch}. */
    private static MutableRecordBatch commitTransactionControlBatch(int baseOffset) {
        try (MemoryRecordsBuilder builder = new MemoryRecordsBuilder(ByteBuffer.allocate(1000), RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE, TimestampType.CREATE_TIME, baseOffset, 1L, 1L, (short) 1, 1, true, true, 1, 1)) {
            builder.appendEndTxnMarker(1L, new EndTransactionMarker(ControlRecordType.COMMIT, 1));
            MemoryRecords controlBatchRecords = builder.build();
            return controlBatchRecords.batchIterator().next();
        }
    }

    /**
     * The per-record encoded bytes of a single batch, decompressing first if needed. For an uncompressed batch
     * this is the same slice arithmetic the encoder uses for splicing; for a compressed batch the bytes are read
     * from the decompressed block, which is what the encoder splices from.
     */
    private static List<byte[]> decompressedRecordSlices(MemoryRecords records) {
        DefaultRecordBatch batch = (DefaultRecordBatch) single(records);
        ByteBuffer block;
        if (batch.compressionType() == CompressionType.NONE) {
            block = blockOf(batch);
        }
        else {
            try (InputStream in = batch.recordInputStream(BufferSupplier.create())) {
                block = ByteBuffer.wrap(in.readAllBytes());
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        List<byte[]> out = new ArrayList<>();
        int cursor = 0;
        for (Record record : batch) {
            int len = record.sizeInBytes();
            byte[] bytes = new byte[len];
            ByteBuffer slice = block.duplicate();
            slice.position(cursor).limit(cursor + len);
            slice.get(bytes);
            out.add(bytes);
            cursor += len;
        }
        return out;
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(UTF_8));
    }

    private static HeaderView viewHeader(String key, String value) {
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(value.getBytes(UTF_8)).asReadOnlyBuffer());
    }

    /** The deepest non-null cause of the throwable — the engine wraps plugin/encoder failures in a stage. */
    private static Throwable rootCause(Throwable t) {
        Throwable current = t;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    /** A delete-horizon batch: base timestamp carries the horizon, not a record time. */
    private static MemoryRecords deleteHorizonBatch() {
        ByteBufferOutputStream bufferStream = new ByteBufferOutputStream(1024);
        try (MemoryRecordsBuilder builder = new MemoryRecordsBuilder(bufferStream, RecordBatch.MAGIC_VALUE_V2,
                Compression.NONE, TimestampType.CREATE_TIME, 0L, 0L, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, 1024, 100L)) {
            builder.append(50L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8));
            return builder.build();
        }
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

    private static MutableRecordBatch single(MemoryRecords records) {
        List<MutableRecordBatch> batches = new ArrayList<>();
        records.batches().forEach(batches::add);
        assertThat(batches).hasSize(1);
        return batches.get(0);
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

    /** The raw (possibly compressed) record-block bytes of a single-batch {@link MemoryRecords}. */
    private static byte[] recordBlockBytes(MemoryRecords records) {
        ByteBuffer block = blockOf(single(records));
        byte[] bytes = new byte[block.remaining()];
        block.get(bytes);
        return bytes;
    }

    /** The per-record encoded bytes of a single, uncompressed batch, in order. */
    private static List<byte[]> perRecordBytes(MemoryRecords records) {
        DefaultRecordBatch batch = (DefaultRecordBatch) single(records);
        ByteBuffer block = blockOf(batch);
        List<byte[]> out = new ArrayList<>();
        int cursor = 0;
        for (Record record : batch) {
            int len = record.sizeInBytes();
            byte[] bytes = new byte[len];
            ByteBuffer slice = block.duplicate();
            slice.position(cursor).limit(cursor + len);
            slice.get(bytes);
            out.add(bytes);
            cursor += len;
        }
        return out;
    }

    /**
     * Reconstructs the batch's record-block slice (the published API exposes none), the same way the
     * engine's encoder does.
     */
    private static ByteBuffer blockOf(MutableRecordBatch batch) {
        ByteBuffer copy = ByteBuffer.allocate(batch.sizeInBytes());
        batch.writeTo(copy);
        copy.flip();
        copy.position(DefaultRecordBatch.RECORD_BATCH_OVERHEAD);
        return copy.slice();
    }

    private static void assertAllValid(MemoryRecords records) {
        for (MutableRecordBatch batch : records.batches()) {
            assertThat(batch.isValid()).isTrue();
        }
    }

    private static byte[] bytes(MemoryRecords records) {
        ByteBuffer buffer = records.buffer().duplicate();
        byte[] array = new byte[buffer.remaining()];
        buffer.get(array);
        return array;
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
