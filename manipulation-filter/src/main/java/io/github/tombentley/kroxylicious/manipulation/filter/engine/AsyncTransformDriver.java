/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * <p>The asynchronous, bounded-window driver behind {@link RecordFrames}' {@code applyAsync} terminals. It
 * runs a single pass over the batches: it pulls record views in order, hands each to the (async) record
 * transform, and keeps a bounded number of transforms outstanding, while emitting the encoded batches in
 * strict batch/offset order.</p>
 *
 * <h2>The window</h2>
 * <p>The window size {@code W} is a hard bound on in-flight transforms: a record's transform is started only
 * while fewer than {@code W} of the issuing batch's earlier transforms remain uncompleted
 * ({@code issued - resolved < W}), so at most {@code W} transforms are running at once — even inside a batch
 * larger than the window.</p>
 *
 * <p>Emission is per batch and in strict batch/offset order. A new batch is opened only while admitted-but-not-yet-emitted records stay below {@code W}
 * ({@code issued - emitted < W}), so a slow head batch caps read-ahead and blocks emission rather than the whole
 * stream being read into memory behind it. Because a batch emits atomically (all its records at once), the
 * decoded records held are bounded by {@code W} plus the size of the batch currently open — {@code W + decoded
 * batch} (exactly {@code W} for single-record batches, the {@code linger.ms=0} case this is designed for).</p>
 *
 * <h2>Threading</h2>
 * <p>All state is mutated only on the assembly thread ({@link TransformOptions#executor()}). The terminal must
 * be invoked on that thread, and transform completions are marshalled back onto it. A re-entrancy guard
 * ({@link #pumping}) makes a synchronously-completing transform (a warm cache, or {@code keep()}) safe: it
 * flows straight through without a thread hop and without permanently holding a window slot.</p>
 *
 * <h2>Errors</h2>
 * <p>Fail-only: any record-transform failure (or a synchronous error while opening a batch) completes the
 * returned stage exceptionally; later completions become no-ops.</p>
 */
final class AsyncTransformDriver {

    private final Iterator<MutableRecordBatch> batchIt;
    private final BatchTransform batchTransform;
    private final RecordEditor transform;
    private final ByteBufferOutputStream out;
    private final int window;
    private final Executor executor;
    private final DecodeLimits decodeLimits;
    private final CompletableFuture<MemoryRecords> result = new CompletableFuture<>();

    /** Batch slots in batch order; emission is strictly from the head. */
    private final Deque<Slot> queue = new ArrayDeque<>();
    /** The batch currently being fed into the window (null between batches). */
    private @Nullable Slot openSlot;
    /** Total data records admitted (transform started). */
    private long issued;
    /** Total data records resolved (transform completed). */
    private long resolved;
    /** Total data records emitted. */
    private long emitted;
    /** Ordinal assigned to the next data (non-control) batch; control batches report -1. */
    private int dataOrdinal;

    /** Re-entrancy guard for {@link #pump()} (single assembly thread). */
    private boolean pumping;
    private boolean pumpAgain;

    AsyncTransformDriver(MemoryRecords records,
                         BatchTransform batchTransform,
                         RecordEditor transform,
                         ByteBufferOutputStream out,
                         TransformOptions options) {
        this.batchIt = records.batches().iterator();
        this.batchTransform = Objects.requireNonNull(batchTransform);
        this.transform = Objects.requireNonNull(transform);
        this.out = Objects.requireNonNull(out);
        this.window = options.windowSize();
        this.executor = options.executor();
        this.decodeLimits = new DecodeLimits(options.maxDecompressedBatchBytes(), options.maxRecordsPerBatch());
    }

    CompletionStage<MemoryRecords> run() {
        pump();
        return result;
    }

    private void pump() {
        if (pumping) {
            // Re-entered from an inline (warm) completion; let the active pump pick it up.
            pumpAgain = true;
            return;
        }
        pumping = true;
        try {
            do {
                pumpAgain = false;
                step();
            } while (pumpAgain);
        }
        finally {
            pumping = false;
        }
    }

    private void step() {
        try {
            boolean progress = true;
            while (progress && !result.isDone()) {
                progress = false;

                // Emit ready batches from the head, in order.
                while (!queue.isEmpty() && queue.peekFirst().ready()) {
                    Slot slot = queue.removeFirst();
                    emit(slot);
                    emitted += slot.recordCount();
                    progress = true;
                }

                // Admit records. Two gates bound memory:
                // 1. a new batch is opened only while fewer than W admitted records remain un-emitted
                // (read-ahead bound);
                // 2. a record of the open batch is issued only while fewer than W issued records remain
                // un-resolved (in-flight bound — W is a real cap on concurrent transforms, even mid-batch).
                while (true) {
                    if (openSlot != null && !openSlot.allIssued()) {
                        if (issued - resolved >= window) {
                            // The in-flight window is full; completions will re-enter via onRecordDone.
                            break;
                        }
                        issueRecord(openSlot, openSlot.nextIndex++);
                        progress = true;
                        if (result.isDone()) {
                            return;
                        }
                        continue;
                    }
                    openSlot = null;
                    if (issued - emitted >= window || !batchIt.hasNext()) {
                        break;
                    }
                    openSlot = openNext();
                    progress = true;
                }
            }

            if (!result.isDone() && queue.isEmpty() && openSlot == null && !batchIt.hasNext()) {
                finish();
            }
        }
        catch (RuntimeException e) {
            fail(e);
        }
    }

    /**
     * Opens the next batch, appending its slot to the queue. Returns the slot if it is a data batch with
     * records to issue, or {@code null} for a control or empty batch (which is queued ready-to-emit and needs
     * no records issued).
     */
    private @Nullable Slot openNext() {
        MutableRecordBatch batch = batchIt.next();
        if (batch.isControlBatch()) {
            // Control batches are opaque and order-sensitive: copy verbatim, never transform.
            queue.addLast(Slot.control(batch));
            return null;
        }
        BatchViewImpl batchView = new BatchViewImpl(batch, dataOrdinal++, decodeLimits);
        BatchEdit batchEdit = batchTransform.transform(batchView);
        List<RecordView> views = new ArrayList<>();
        for (RecordView view : batchView.records()) {
            views.add(view);
        }
        Slot slot = Slot.data(batch, batchView, batchEdit, views);
        queue.addLast(slot);
        return views.isEmpty() ? null : slot;
    }

    private void issueRecord(Slot slot, int index) {
        BatchView batchView = Objects.requireNonNull(slot.batchView);
        // The interface declares the stage @Nullable: a buggy plugin may return null at runtime, and the
        // driver fails closed with attribution rather than surfacing a bare NPE.
        CompletionStage<RecordEdit> stage = transform.transform(batchView, slot.views.get(index));
        if (stage == null) {
            // Fail closed with attribution, not a naked NPE inside marshal().
            throw new IllegalStateException("record transform returned a null stage for offset " + slot.views.get(index).offset()
                    + " (batch ordinal " + batchView.batchOrdinal() + ")");
        }
        issued++;
        marshal(stage).whenComplete((edit, error) -> onRecordDone(slot, index, edit, error));
    }

    /**
     * Marshals a transform's completion onto the assembly thread, unless it has already completed — in which
     * case it is left on the current (assembly) thread so the warm path pays no thread hop.
     *
     * <p>A stage returned by a transform may be any {@code CompletionStage}; it need not be backed by a
     * {@link CompletableFuture} and there is no {@code isDone()} on the interface, so completion is probed
     * with a non-async completion action (which runs inline for an already-complete stage). If the probe
     * observes completion, the stage is returned as-is; otherwise completion is hopped through the executor
     * via {@code whenCompleteAsync}, which works for any stage whether or not it has already completed by
     * the time the hop is attached.</p>
     */
    private CompletionStage<RecordEdit> marshal(CompletionStage<RecordEdit> stage) {
        boolean[] done = { false };
        stage.whenComplete((edit, error) -> done[0] = true);
        if (done[0]) {
            return stage;
        }
        return stage.whenCompleteAsync((edit, error) -> {
            // no-op: hop only, so the callback that consumes the edit runs on the assembly executor
        }, executor);
    }

    private void onRecordDone(Slot slot, int index, @Nullable RecordEdit edit, @Nullable Throwable error) {
        if (result.isDone()) {
            return;
        }
        if (error != null) {
            fail(error);
            return;
        }
        if (edit == null) {
            // Fail closed with attribution: a completed stage carrying no edit is a plugin bug, not a keep().
            fail(new IllegalStateException("record transform completed with a null edit for offset "
                    + slot.views.get(index).offset()
                    + " (batch ordinal " + Objects.requireNonNull(slot.batchView).batchOrdinal() + ")"));
            return;
        }
        slot.edits[index] = edit;
        slot.resolved++;
        resolved++;
        pump();
    }

    private void emit(Slot slot) {
        if (slot.control) {
            slot.batch.writeTo(out);
        }
        else {
            RecordFrames.encodeBatch(out, slot.batch, Objects.requireNonNull(slot.batchEdit), slot.views, Arrays.asList(slot.edits));
        }
    }

    private void finish() {
        ByteBuffer buffer = out.buffer();
        buffer.flip();
        result.complete(MemoryRecords.readableRecords(buffer));
    }

    private void fail(Throwable error) {
        result.completeExceptionally(unwrap(error));
    }

    private static Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        return error;
    }

    /**
     * A batch awaiting its records' edits before it can be encoded. A control (or empty) slot carries no
     * records and is ready to emit immediately; a data slot is ready once every record's edit has resolved.
     */
    private static final class Slot {

        private final MutableRecordBatch batch;
        private final boolean control;
        private final @Nullable BatchView batchView;
        private final @Nullable BatchEdit batchEdit;
        private final List<RecordView> views;
        private final RecordEdit[] edits;
        private int nextIndex;
        private int resolved;

        private Slot(MutableRecordBatch batch, boolean control, @Nullable BatchView batchView,
                     @Nullable BatchEdit batchEdit, List<RecordView> views) {
            this.batch = batch;
            this.control = control;
            this.batchView = batchView;
            this.batchEdit = batchEdit;
            this.views = views;
            this.edits = new RecordEdit[views.size()];
        }

        static Slot control(MutableRecordBatch batch) {
            return new Slot(batch, true, null, null, List.of());
        }

        static Slot data(MutableRecordBatch batch, BatchView batchView, BatchEdit batchEdit, List<RecordView> views) {
            return new Slot(batch, false, batchView, batchEdit, views);
        }

        int recordCount() {
            return views.size();
        }

        boolean allIssued() {
            return nextIndex >= views.size();
        }

        boolean ready() {
            return control || resolved == views.size();
        }
    }
}
