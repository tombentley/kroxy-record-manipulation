/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>Views and edits over Kafka record batches, plus an asynchronous, bounded-window driver that applies the
 * edits to produce new batches. This package provides the read/edit/encode layer that the Kroxylicious
 * record-manipulation filter is built on; it is also usable directly as a library.</p>
 *
 * <p>It contains:</p>
 * <ul>
 *   <li>read-only views — {@link io.github.tombentley.kroxylicious.manipulation.records.BatchView} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.records.RecordView} — over record batches,</li>
 *   <li>the edit model — {@link io.github.tombentley.kroxylicious.manipulation.records.RecordEdit},
 *       {@link io.github.tombentley.kroxylicious.manipulation.records.BatchEdit} and their header/member flavours,
 *       along with {@link io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord}, the resolved
 *       form of a record after an edit has been applied,</li>
 *   <li>a byte-splicing encoder, and the asynchronous, bounded-window driver
 *       ({@link io.github.tombentley.kroxylicious.manipulation.records.RecordFrames} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.records.TransformOptions}) that applies edits in
 *       the original batch/record order, emitting batches atomically.</li>
 * </ul>
 *
 * <p>Minimal shape of use:</p>
 *
 * <pre>{@code
 * RecordEditor editor = (batch, record) ->
 *         CompletableFuture.completedFuture(RecordEdit.value(mask(record.value())));
 *
 * CompletionStage<MemoryRecords> result = RecordFrames.of(records)      // records from the wire
 *         .applyAsync(editor, out,                                     // out: buffer to write into
 *                 TransformOptions.builder()
 *                         .windowSize(50)
 *                         .executor(executor)                              // the thread that applies the transforms
 *                         .build());
 *
 * MemoryRecords transformed = result.toCompletableFuture().join();        // wraps `out`'s buffer
 * }</pre>
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li>Everything derived from the wire buffer is valid only for the duration of the record's transform —
 *       views, buffers, {@link io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord}. Do not
 *       retain them, hand them to another thread, or use them after the transform returns.</li>
 *   <li>A manipulation that makes no edits emits the batches <em>byte-for-byte</em>; unedited records in an
 *       edited batch are spliced in with their original bytes. Record offsets, the producer id and epoch, the
 *       base sequence, the transactional flag and the partition leader epoch are not editable — they survive
 *       any edit the model permits. Control batches are copied verbatim, never decoded.</li>
 *   <li>All-keep input yields output identical to the input; edits to legacy (magic &lt; 2) batches, and
 *       timestamp shifts of delete-horizon batches, fail the batch rather than mis-encode it.</li>
 *   <li>The edit model is last-writer-wins per member within a record. {@code RecordEdit.keep()} is the
 *       identity. Where an edit does not change a record's headers, the resolved record carries the original
 *       record's header list object; anything beyond that (e.g. identity of members) is unspecified.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord} is, by contract,
 *       exactly what the encoder writes: every later step and the wire output observe the same bytes.</li>
 *   <li>Batches are emitted in strict wire order, and each batch atomically. At most {@code windowSize}
 *       transforms per batch pass are in flight; the exact admission timing is unspecified.</li>
 *   <li>Decompression is checked against a cap <em>before</em> offending bytes are materialised
 *       ({@link io.github.tombentley.kroxylicious.manipulation.records.DecodeLimits}); exceeding the cap
 *       fails that batch, nothing is emitted for it.</li>
 * </ul>
 *
 * <p><b>The buffer-view contract.</b> Every {@code ByteBuffer} the SPI hands out for reading — record keys and
 * values, header values, resolved key/value views — is an independent read-only view onto shared memory. Each
 * accessor call returns a fresh view positioned at 0; {@code position} and {@code limit} belong to the caller,
 * and repositioning, flipping or draining one returned view never affects any other view of the same bytes,
 * including the views returned by earlier or later calls. Content-modifying calls ({@code put} and friends,
 * {@code compact}) throw {@link java.nio.ReadOnlyBufferException}. The views share memory with the record block
 * and remain valid only for the duration of the record's transform — do not retain them, do not write through
 * them, do not hand them to another thread.</p>
 *
 * <p>Everything here treats the source record block as read-only slices into the wire buffer; records and batches
 * are never mutated in place. The implementation builds on
 * {@code io.kroxylicious.kafka.common.record.internal.*} types, which Kroxylicious does not promise stability
 * for; projects consuming this package should pin the Kroxylicious version they are compiled against.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.records;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
