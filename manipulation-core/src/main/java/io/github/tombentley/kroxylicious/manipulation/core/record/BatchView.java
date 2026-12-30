/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;

/**
 * An immutable, read-only view of a single record batch: its (immutable) framing metadata plus lazy access to
 * the records it contains. Iterating {@link #records()} decodes — and, for a compressed batch, decompresses —
 * the records, materializing the decompressed block in memory.
 *
 * <p>The caller must not retain the view, its records, or any buffers obtained from them beyond the lifetime
 * of the underlying batch memory.</p>
 */
public interface BatchView {

    /**
     * {@return the base offset of the batch}
     */
    long baseOffset();

    /**
     * {@return the last offset of the batch (inclusive)}
     */
    long lastOffset();

    /**
     * {@return the magic (record format version) of the batch}
     */
    byte magic();

    /**
     * {@return the max timestamp of the batch}
     */
    long maxTimestamp();

    /**
     * {@return the timestamp type of the batch}
     */
    TimestampType timestampType();

    /**
     * {@return the compression codec of the batch}
     */
    CompressionType compression();

    /**
     * {@return the producer id, or -1 if there is none}
     */
    long producerId();

    /**
     * {@return the producer epoch, or -1 if there is none}
     */
    short producerEpoch();

    /**
     * {@return the base sequence number, or -1 if there is none}
     */
    int baseSequence();

    /**
     * {@return the partition leader epoch, or -1 if unknown}
     */
    int partitionLeaderEpoch();

    /**
     * {@return true if the batch is transactional}
     */
    boolean isTransactional();

    /**
     * The batch's ordinal within this partition's batch iteration: the 0-based index among the data
     * (non-control) batches, in wire order. Control batches report {@code -1} — they are never handed to a
     * transform and carry no meaningful position in the data sequence.
     *
     * <p>For diagnostics: logs and metrics attributing a failure or an edit to a batch within a partition.
     * It is not the {@code batchIndex} carried by record-error lists in produce error responses (KIP-467),
     * which names a record's position within its batch. Empty data batches consume an ordinal even though they
     * carry no records.</p>
     *
     * @return the 0-based data-batch ordinal, or {@code -1} for a control batch
     */
    int batchOrdinal();

    /**
     * {@return true if this is a control batch (never handed to a record transform)}
     */
    boolean isControlBatch();

    /**
     * {@return the number of records in the batch}
     *
     * <p>For legacy (magic &lt; 2) batches the count is not stored and this returns {@code 0}; do not use it
     * to validate a legacy batch. Control batches report the control record ({@code 1}).</p>
     */
    int numRecords();

    /**
     * {@return the records of the batch, in order}
     */
    Iterable<RecordView> records();
}
