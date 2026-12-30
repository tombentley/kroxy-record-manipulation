/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The wire engine: the bounded-window, ordered-emission driver that applies edits to produce new record
 * batches, and the byte-splicing encoder behind it. Ported from the Kroxylicious record-manipulation
 * investigation (it keeps the Kroxylicious Authors copyright headers; see {@code CONTRIBUTING.md} and
 * {@code etc/license-kroxylicious.txt}).
 *
 * <p>It contains:</p>
 * <ul>
 *   <li>a handle over a sequence of record batches together with the asynchronous terminals that transform them
 *       ({@link io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordFrames} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.filter.engine.TransformOptions}),</li>
 *   <li>the per-batch and per-record transform interfaces
 *       ({@link io.github.tombentley.kroxylicious.manipulation.filter.engine.BatchTransform},
 *       {@link io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordEditor}),</li>
 *   <li>the {@link io.github.tombentley.kroxylicious.manipulation.filter.engine.DecompressionLimitException}
 *       raised when a batch exceeds the decode caps before offending bytes are materialised.</li>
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
 * <p>Batches are emitted in strict wire order, each atomically; at most {@code windowSize} transforms per batch
 * pass are in flight; unedited records in an edited batch are spliced in byte-identically; a manipulation that
 * makes no edits emits the batches byte-for-byte. The views and the edit model it operates on live in
 * {@code manipulation-core} ({@code io.github.tombentley.kroxylicious.manipulation.core.record}); the buffer-view
 * contract is documented there. The implementation builds on
 * {@code io.kroxylicious.kafka.common.record.internal.*} types, which Kroxylicious does not promise stability
 * for; pin the Kroxylicious version you are compiled against.</p>
 *
 * <p>Internal to the project: not covered by the SPI-compatibility policy and may change in any release. It is
 * host-only machinery for the record-manipulation filter; the engine is not a plugin-facing surface.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
