/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the reservation estimate charged to the inflight budget per message: uncompressed batches reserve their
 * exact size, compressed batches reserve {@code compressed × compressionRatio}, the total is multiplied by
 * {@code outputToInputSizeRatio}, and everything saturates rather than overflowing.
 */
class MessageChargeTest {

    private static final String TOPIC = "orders";
    private static final double DECOMPRESSION = 4.0;
    private static final double EXPANSION = 2.0;

    @Test
    void uncompressedBatchReservesExactBytesTimesExpansion() {
        MemoryRecords records = records("a", "b", "c");

        long charge = MessageCharge.of(workItems(records), DECOMPRESSION, EXPANSION);

        int bytes = records.buffer().remaining();
        assertThat(charge).isEqualTo((long) (bytes * EXPANSION));
    }

    @Test
    void snappyBatchReservesCompressedBytesTimesBothRatios() {
        MemoryRecords records = MemoryRecords.withRecords(0L, Compression.snappy().build(),
                new SimpleRecord(100L, "k0".getBytes(UTF_8), new byte[4096]),
                new SimpleRecord(101L, "k1".getBytes(UTF_8), new byte[4096]));

        long charge = MessageCharge.of(workItems(records), DECOMPRESSION, EXPANSION);

        int compressed = records.buffer().remaining();
        assertThat(charge).isEqualTo((long) (compressed * DECOMPRESSION * EXPANSION));
    }

    @Test
    void zstdBatchReservesCompressedBytesTimesBothRatios() {
        MemoryRecords records = MemoryRecords.withRecords(0L, Compression.zstd().build(),
                new SimpleRecord(100L, "k0".getBytes(UTF_8), new byte[8192]));

        long charge = MessageCharge.of(workItems(records), DECOMPRESSION, EXPANSION);

        int compressed = records.buffer().remaining();
        assertThat(charge).isEqualTo((long) (compressed * DECOMPRESSION * EXPANSION));
    }

    @Test
    void expansionIsAppliedToTheSumOfUncompressedAndCompressedBatches() {
        MemoryRecords mixed = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k0".getBytes(UTF_8), "x".getBytes(UTF_8)));

        long uncompressedCharge = MessageCharge.of(workItems(mixed), DECOMPRESSION, EXPANSION);
        long headroomOnlyCharge = MessageCharge.of(workItems(mixed), DECOMPRESSION, 1.0);

        // with outputToInputSizeRatio == 1 the estimate is just the decode-side sum
        assertThat(uncompressedCharge).isEqualTo(headroomOnlyCharge * 2);
    }

    @Test
    void chargeSaturatesRatherThanOverflows() {
        MemoryRecords records = records("a");

        long charge = MessageCharge.of(workItems(records), 1e18, 1e18);

        assertThat(charge).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void emptyWorkItemsChargeNothing() {
        assertThat(MessageCharge.of(List.of(), DECOMPRESSION, EXPANSION)).isZero();
    }

    private static MemoryRecords records(String... values) {
        List<io.kroxylicious.kafka.common.record.internal.Record> records = new java.util.ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(RecordTestUtils.record(i, RecordTestUtils.DEFAULT_TIMESTAMP, null, values[i].getBytes(UTF_8),
                    new io.kroxylicious.kafka.common.header.Header[0]));
        }
        return RecordTestUtils.memoryRecords(records);
    }

    private static List<PartitionWorkItem> workItems(MemoryRecords records) {
        return List.of(new PartitionWorkItem(TOPIC, 0, Subject.anonymous(), records, List.of(), r -> {
        }, c -> {
        }));
    }
}
