/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

/**
 * <p>A handle over a sequence of record batches (a proxy-friendly replacement for working with
 * {@code MemoryRecords} directly).
 * It supports reading the batches/records as immutable {@link BatchView}s and
 * {@link RecordView}s, and applying directional transforms to produce a new {@link MemoryRecords}.</p>
 *
 * <p>
 * A batch with no record edits and no batch edit is copied through
 * verbatim (header, CRC and all); an edited batch is handed to {@link BatchEncoder}, which splices unedited
 * records byte-for-byte, re-encoding only the edited ones, collapsing a uniform timestamp shift to a header-only
 * rewrite, and retaining an empty batch header when every record is dropped. Transforms are asynchronous: a bounded
 * window of concurrent per-record transforms is driven via {@link AsyncTransformDriver} while emitting batches in
 * order. (There is deliberately no synchronous terminal: a synchronous transform is a {@code completedFuture}, which
 * the driver streams through inline.)</p>
 *
 * <p>Batches obtained from {@link #batches()} carry a {@linkplain BatchView#batchOrdinal() batch ordinal}:
 * the 0-based index of the batch among the data (non-control) batches, in wire order. Control batches report
 * {@code -1}.</p>
 */
public final class RecordFrames {

    private final MemoryRecords records;

    RecordFrames(MemoryRecords records) {
        this.records = Objects.requireNonNull(records);
    }

    /**
     * Create a handle over the given records.
     * @param records the records to wrap; must not be null and must hold {@link MemoryRecords} —
     *                kroxylicious hands filters {@code MemoryRecords}; other {@link BaseRecords} implementations
     *                (e.g. {@code FileRecords}) are rejected rather than failing with a {@code ClassCastException}.
     * @return the handle
     * @throws NullPointerException if {@code records} is null
     * @throws IllegalArgumentException if {@code records} is not a {@link MemoryRecords}
     */
    public static RecordFrames of(BaseRecords records) {
        Objects.requireNonNull(records, "records must not be null");
        if (!(records instanceof MemoryRecords memoryRecords)) {
            throw new IllegalArgumentException(
                    "RecordFrames requires MemoryRecords, but got " + records.getClass().getName()
                            + " — other BaseRecords implementations are not supported");
        }
        return new RecordFrames(memoryRecords);
    }

    /**
     * {@return the batches, as immutable views, in order (control and empty batches are included)}
     */
    public Iterable<BatchView> batches() {
        return () -> new Iterator<>() {
            private final Iterator<MutableRecordBatch> delegate = records.batches().iterator();
            private int dataOrdinal;

            @Override
            public boolean hasNext() {
                return delegate.hasNext();
            }

            @Override
            public BatchView next() {
                MutableRecordBatch batch = delegate.next();
                return new BatchViewImpl(batch, ordinal(batch));
            }

            private int ordinal(MutableRecordBatch batch) {
                return batch.isControlBatch() ? -1 : dataOrdinal++;
            }
        };
    }

    CompletionStage<MemoryRecords> applyInternalAsync(BatchTransform batchTransform,
                                                      RecordEditor transform,
                                                      ByteBufferOutputStream out,
                                                      TransformOptions options) {
        Objects.requireNonNull(out);
        Objects.requireNonNull(options);
        return new AsyncTransformDriver(records, batchTransform, transform, out, options).run();
    }

    /**
     * Encode a single (non-control) batch into {@code out}: a pristine batch (no batch edit and every record
     * kept) is copied through byte-for-byte, otherwise it is handed to {@link BatchEncoder}. Shared by the
     * asynchronous driver and any future terminals so they produce byte-identical output for the same edits.
     * @param out the output buffer
     * @param batch the source batch
     * @param batchEdit the batch-level edit
     * @param views the records' views, in batch order
     * @param edits the per-record edits, aligned with {@code views}
     */
    static void encodeBatch(ByteBufferOutputStream out,
                            MutableRecordBatch batch,
                            BatchEdit batchEdit,
                            List<RecordView> views,
                            List<RecordEdit> edits) {
        boolean modified = !batchEdit.isKeep();
        for (RecordEdit edit : edits) {
            modified |= !edit.isKeep();
        }
        if (!modified) {
            // Pristine copy: nothing changed, so copy the batch through byte-for-byte.
            batch.writeTo(out);
        }
        else {
            BatchEncoder.encode(out, batch, batchEdit, views, edits);
        }
    }

    /**
     * Apply a record transform asynchronously, writing the result into {@code out}.
     *
     * <p>Ownership: on successful completion the returned {@link MemoryRecords} wraps {@code out}'s buffer —
     * the caller must not read from or write to it afterwards, nor hand it to any other operation. If the stage
     * completes exceptionally, {@code out} holds partial data and must be discarded.</p>
     *
     * <p>Fail-closed: if any record or batch transform fails, or a batch cannot be encoded, the stage completes
     * exceptionally and nothing partial is emitted. The type and structure of the exception (and any wrapping)
     * are unspecified; callers must not rely on them.</p>
     *
     * @param transform the record transform
     * @param out the output buffer (consumed on success; discarded on failure)
     * @param options the window size and assembly executor
     * @return a stage completing with the transformed records, or completing exceptionally if any record
     *         transform fails
     */
    public CompletionStage<MemoryRecords> applyAsync(RecordEditor transform,
                                                     ByteBufferOutputStream out,
                                                     TransformOptions options) {
        return applyAsync(BatchTransform.keep(), transform, out, options);
    }

    /**
     * Apply a batch and record transform asynchronously, writing the result into {@code out}.
     *
     * <p>Ownership: on successful completion the returned {@link MemoryRecords} wraps {@code out}'s buffer —
     * the caller must not read from or write to it afterwards, nor hand it to any other operation. If the stage
     * completes exceptionally, {@code out} holds partial data and must be discarded.</p>
     *
     * <p>Fail-closed: if any record or batch transform fails, or a batch cannot be encoded, the stage completes
     * exceptionally and nothing partial is emitted. The type and structure of the exception (and any wrapping)
     * are unspecified; callers must not rely on them.</p>
     *
     * @param batchTransform the batch transform
     * @param transform the record transform
     * @param out the output buffer (consumed on success; discarded on failure)
     * @param options the window size and assembly executor
     * @return a stage completing with the transformed records, or completing exceptionally if any record
     *         transform fails
     */
    public CompletionStage<MemoryRecords> applyAsync(BatchTransform batchTransform,
                                                     RecordEditor transform,
                                                     ByteBufferOutputStream out,
                                                     TransformOptions options) {
        Objects.requireNonNull(batchTransform);
        Objects.requireNonNull(transform);
        return applyInternalAsync(batchTransform, transform, out, options);
    }

}
