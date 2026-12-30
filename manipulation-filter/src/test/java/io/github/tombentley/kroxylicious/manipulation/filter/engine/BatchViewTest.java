/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

class BatchViewTest {

    @Test
    void exposesFramingMetadataOfAnUncompressedBatch() {
        MemoryRecords input = MemoryRecords.withRecords(5L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(250L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        BatchView view = view(input);

        assertThat(view.baseOffset()).isEqualTo(5L);
        assertThat(view.lastOffset()).isEqualTo(6L);
        assertThat(view.magic()).isEqualTo((byte) 2);
        assertThat(view.maxTimestamp()).isEqualTo(250L);
        assertThat(view.timestampType()).isEqualTo(TimestampType.CREATE_TIME);
        assertThat(view.compression()).isEqualTo(CompressionType.NONE);
        assertThat(view.producerId()).isEqualTo(-1L);
        assertThat(view.producerEpoch()).isEqualTo((short) -1);
        assertThat(view.baseSequence()).isEqualTo(-1);
        assertThat(view.isTransactional()).isFalse();
        assertThat(view.isControlBatch()).isFalse();
        assertThat(view.batchOrdinal()).isZero();
        assertThat(view.numRecords()).isEqualTo(2);
    }

    @Test
    void exposesCompressionOfACompressedBatch() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.zstd().build(),
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)));

        BatchView view = view(input);

        assertThat(view.compression()).isEqualTo(CompressionType.ZSTD);
        assertThat(view.numRecords()).isEqualTo(1);
    }

    @Test
    void recordsAreExposedInOrderWithTheirMembers() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8),
                        new Header[]{ new RecordHeader("h", bytes("x")) }),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8), new Header[0]));

        List<RecordView> records = new ArrayList<>();
        view(input).records().forEach(records::add);

        assertThat(records).hasSize(2);
        assertThat(records.get(0).offset()).isEqualTo(0L);
        assertThat(records.get(0).timestamp()).isEqualTo(100L);
        assertThat(str(records.get(0).key())).isEqualTo("k0");
        assertThat(str(records.get(0).value())).isEqualTo("v0");
        assertThat(records.get(0).hasKey()).isTrue();
        assertThat(records.get(0).hasValue()).isTrue();
        assertThat(records.get(0).headers()).singleElement()
                .satisfies(h -> {
                    assertThat(h.name()).isEqualTo("h");
                    assertThat(str(h.value())).isEqualTo("x");
                });
        assertThat(records.get(0).sizeInBytes()).isPositive();

        assertThat(records.get(1).offset()).isEqualTo(1L);
        assertThat(records.get(1).headers()).isEmpty();
    }

    @Test
    void recordsDecodeFromACompressedBatch() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.snappy().build(),
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "v0".getBytes(UTF_8)),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), "v1".getBytes(UTF_8)));

        List<String> values = new ArrayList<>();
        view(input).records().forEach(r -> values.add(str(r.value())));

        assertThat(values).containsExactly("v0", "v1");
    }

    @Test
    void tombstoneAndKeylessRecordsAreVisible() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), null),
                new SimpleRecord(101L, null, "v1".getBytes(UTF_8)));

        List<RecordView> records = new ArrayList<>();
        view(input).records().forEach(records::add);

        assertThat(records.get(0).hasValue()).isFalse();
        assertThat(records.get(0).value()).isNull();
        assertThat(records.get(1).hasKey()).isFalse();
        assertThat(records.get(1).key()).isNull();
    }

    @Test
    void controlBatchIsViewable() {
        MutableRecordBatch controlBatch = RecordTestUtils.abortTransactionControlBatch(0);
        BatchView view = new BatchViewImpl(controlBatch, -1);

        assertThat(view.isControlBatch()).isTrue();
        assertThat(view.batchOrdinal()).isEqualTo(-1);
        // the vendored DefaultRecordBatch always reports its record count (an end-txn marker is one record);
        // countOrNull() only returns null for legacy batch implementations
        assertThat(view.numRecords()).isEqualTo(1);
    }

    // --- helpers ---

    private static BatchView view(MemoryRecords records) {
        List<MutableRecordBatch> batches = new ArrayList<>();
        records.batches().forEach(batches::add);
        assertThat(batches).hasSize(1);
        return new BatchViewImpl(batches.get(0), 0);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(java.nio.ByteBuffer buffer) {
        return StandardCharsets.UTF_8.decode(buffer.duplicate()).toString();
    }
}
