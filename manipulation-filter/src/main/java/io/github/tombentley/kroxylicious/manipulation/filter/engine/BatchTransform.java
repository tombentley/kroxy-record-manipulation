/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;

/**
 * Computes a {@link BatchEdit} for each batch. Batch-level edits (compression, batch-wide timestamp transforms)
 * are an independent axis from per-record edits and compose with them.
 *
 * <p>Invoked synchronously by the bounded-window driver, in batch order, on the thread that invokes
 * {@code applyAsync} (the assembly executor, see {@link TransformOptions}) — before any record of the batch
 * is transformed, and never for control batches. It must be fast and must not block; if it throws, the stage
 * completes exceptionally and nothing partial is emitted.</p>
 */
@FunctionalInterface
public interface BatchTransform {

    /**
     * Computes the edit to apply to the given batch.
     * @param batch the batch to transform
     * @return the edit to apply (use {@link BatchEdit#keep()} for no change)
     */
    BatchEdit transform(BatchView batch);

    /**
     * {@return a transform that keeps every batch unchanged}
     */
    static BatchTransform keep() {
        return batch -> BatchEdit.keep();
    }
}
