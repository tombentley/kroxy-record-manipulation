/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.DefaultRecordBatch;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.kafka.common.utils.ByteUtils;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Tests the decode-time caps: a batch may not declare more records than {@code maxRecordsPerBatch}, and may not
 * decode more than {@code maxDecompressedBatchBytes} bytes of record data — including batches whose compressed
 * size is far smaller than their decompressed size (decompression bombs). A batch over a cap fails the transform,
 * fail-closed; a batch under the cap decodes normally. Control batches are never decoded and are exempt.
 */
class DecodeLimitTest {

    private static final Executor DIRECT = Runnable::run;

    @Test
    void batchDeclaringTooManyRecordsFailsTheTransform() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                records(12, new byte[8]));

        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 2L * 1024 * 1024, 10));

        assertLimitExceeded(stage, "declares");
    }

    @ParameterizedTest
    @EnumSource(CompressionType2.class)
    void batchDecodingTooManyBytesFailsTheTransform(CompressionType2 type) {
        Compression compression = type.compression();
        // one-mebibyte values, highly compressible: tiny on the wire, large when decoded
        byte[] value = new byte[1024 * 1024];
        MemoryRecords input = MemoryRecords.withRecords(0L, compression,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), value),
                new SimpleRecord(101L, "k".getBytes(StandardCharsets.UTF_8), value),
                new SimpleRecord(102L, "k".getBytes(StandardCharsets.UTF_8), value),
                new SimpleRecord(103L, "k".getBytes(StandardCharsets.UTF_8), value));

        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 2L * 1024 * 1024, 100));

        assertLimitExceeded(stage, "decompressed");
    }

    @Test
    void batchJustUnderTheByteLimitDecodes() {
        byte[] value = new byte[512 * 1024];
        Arrays.fill(value, (byte) 42);
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.snappy().build(),
                new SimpleRecord(100L, "k0".getBytes(StandardCharsets.UTF_8), value),
                new SimpleRecord(101L, "k1".getBytes(StandardCharsets.UTF_8), value));

        MemoryRecords actual = completed(RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 2L * 1024 * 1024, 100)));

        assertThat(actual.buffer().remaining()).isPositive();
    }

    @Test
    void recordDeclaringGiganticBodyIsRefusedBeforeAnyAllocation() {
        // A valid batch is corrupted so its single record declares ~1 GB in the size varint. The bounded decoder
        // reads that varint, finds it exceeds the remaining budget, and fails — no buffer proportional to the
        // declared size is ever allocated (an allocation-first implementation would die as OutOfMemoryError).
        MemoryRecords valid = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "tiny".getBytes(StandardCharsets.UTF_8)));

        int offset = DefaultRecordBatch.RECORD_BATCH_OVERHEAD;
        ByteBuffer source = valid.buffer().duplicate();
        ByteBuffer dup = source.duplicate();
        dup.position(offset);
        int originalSize = ByteUtils.readVarint(dup);
        int originalVarintLength = ByteUtils.sizeOfVarint(originalSize);

        int attackedSize = 1_000_000_000;
        int attackedPrefix = ByteUtils.sizeOfVarint(attackedSize);
        ByteBuffer spliced = ByteBuffer.allocate(source.remaining() - originalVarintLength + attackedPrefix);
        byte[] header = new byte[offset];
        source.get(header);
        spliced.put(header);
        ByteUtils.writeVarint(attackedSize, spliced);
        ByteBuffer rest = source.slice();
        rest.position(originalVarintLength);
        spliced.put(rest);
        spliced.flip();
        MemoryRecords attacked = MemoryRecords.readableRecords(spliced);

        CompletionStage<MemoryRecords> stage = RecordFrames.of(attacked).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 2L * 1024 * 1024, 100));

        assertLimitExceeded(stage, "declares a record of");
    }

    @Test
    void legacyCompressedBatchOverLimitFailsBeforeDecoding() {
        // a highly compressible payload: tiny on the wire, large deflated — the pre-flight guard must stop it
        byte[] value = new byte[4 * 1024 * 1024];
        MemoryRecords legacy = MemoryRecords.withRecords((byte) 1, Compression.snappy().build(),
                new SimpleRecord(100L, null, value));

        CompletionStage<MemoryRecords> stage = RecordFrames.of(legacy).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 1024 * 1024, 100)); // 1 MiB cap

        Throwable thrown = catchThrowable(() -> stage.toCompletableFuture().join());
        assertThat(thrown).isInstanceOfSatisfying(java.util.concurrent.CompletionException.class,
                completion -> assertThat(completion.getCause())
                        .isInstanceOfSatisfying(DecompressionLimitException.class,
                                limit -> assertThat(limit.getMessage()).contains("decompresses to more than")));
    }

    @Test
    void recordWithTooManyHeadersIsRefusedBeforeMaterializing() {
        // ~2 bytes of wire format per header, but ~100 bytes of objects; the decoder must refuse before building them
        Header[] headers = new Header[DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD + 1];
        Arrays.fill(headers, new RecordHeader("h", new byte[0]));
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8), headers));

        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 64L * 1024 * 1024, 100));

        assertLimitExceeded(stage, "headers");
    }

    @Test
    void recordWithManyHeadersBelowTheCeilingDecodes() {
        Header[] headers = new Header[1_000];
        for (int i = 0; i < headers.length; i++) {
            headers[i] = new RecordHeader("h" + i, new byte[0]);
        }
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8), headers));

        MemoryRecords actual = completed(RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 64L * 1024 * 1024, 100)));

        assertThat(actual.buffer().remaining()).isPositive();
    }

    @Test
    void headerObjectOverheadIsChargedAgainstTheByteBudget() {
        // 10,000 zero-length headers: ~20 KB on the wire, ~1.28 MB of objects — exceeds a 1 MiB cap on
        // object overhead even though the body bytes alone would fit comfortably
        Header[] headers = new Header[DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD];
        Arrays.fill(headers, new RecordHeader("h", new byte[0]));
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8), headers));

        CompletionStage<MemoryRecords> stage = RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 1024 * 1024, 100)); // 1 MiB cap

        assertLimitExceeded(stage, "object overhead");
    }

    @Test
    void controlBatchBypassesDecodeLimits() {
        MutableRecordBatch controlBatch = RecordTestUtils.abortTransactionControlBatch(0);
        MemoryRecords input = RecordTestUtils.memoryRecords(controlBatch);

        // control batches are never decoded: even a 1-record cap with a 1-byte cap does not trip
        MemoryRecords actual = completed(RecordFrames.of(input).applyAsync(
                (batch, record) -> CompletableFuture.completedFuture(RecordEdit.keep()),
                newBuffer(), options(4, 1, 1)));

        assertThat(actual.batches().iterator().hasNext()).isTrue();
    }

    @Test
    void transformOptionsValidateCaps() {
        var builder = TransformOptions.builder().executor(DIRECT);
        assertThatThrownBy(() -> builder.maxDecompressedBatchBytes(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TransformOptions.builder().executor(DIRECT).maxDecompressedBatchBytes(-5))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TransformOptions.builder().executor(DIRECT).maxRecordsPerBatch(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TransformOptions.builder().executor(DIRECT).maxRecordsPerBatch(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void transformOptionsDefaultsAreTheShippedCaps() {
        var options = TransformOptions.builder().executor(DIRECT).build();
        assertThat(options.maxDecompressedBatchBytes()).isEqualTo(64L * 1024 * 1024);
        assertThat(options.maxRecordsPerBatch()).isEqualTo(10_000);
    }

    private static SimpleRecord[] records(int count, byte[] value) {
        SimpleRecord[] records = new SimpleRecord[count];
        for (int i = 0; i < count; i++) {
            records[i] = new SimpleRecord(100L + i, "k".getBytes(StandardCharsets.UTF_8), value);
        }
        return records;
    }

    private static void assertLimitExceeded(CompletionStage<MemoryRecords> stage, String messagePart) {
        Throwable thrown = catchThrowable(() -> stage.toCompletableFuture().join());
        assertThat(thrown).isInstanceOfSatisfying(java.util.concurrent.CompletionException.class,
                completion -> assertThat(completion.getCause())
                        .isInstanceOfSatisfying(DecompressionLimitException.class,
                                limit -> assertThat(limit.getMessage()).contains(messagePart)));
    }

    private static MemoryRecords completed(CompletionStage<MemoryRecords> stage) {
        return stage.toCompletableFuture().join();
    }

    private static TransformOptions options(int windowSize, long maxDecompressedBatchBytes, int maxRecordsPerBatch) {
        return TransformOptions.builder()
                .windowSize(windowSize)
                .executor(DIRECT)
                .maxDecompressedBatchBytes(maxDecompressedBatchBytes)
                .maxRecordsPerBatch(maxRecordsPerBatch)
                .build();
    }

    private static ByteBufferOutputStream newBuffer() {
        return new ByteBufferOutputStream(1024);
    }

    /** The codecs to exercise, mirrored as an enum so the parameterized test reads naturally. */
    private enum CompressionType2 {
        NONE(Compression.NONE),
        GZIP(Compression.gzip().build()),
        SNAPPY(Compression.snappy().build()),
        LZ4(Compression.lz4().build()),
        ZSTD(Compression.zstd().build());

        private final Compression compression;

        CompressionType2(Compression compression) {
            this.compression = compression;
        }

        Compression compression() {
            return compression;
        }
    }
}
