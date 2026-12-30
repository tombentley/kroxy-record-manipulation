/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * Carries a surviving {@link StepFailure} out of the fold and into the filter's failure handling. The whole
 * partition transform fails with this exception; nothing partial is emitted. The attribution on the carried
 * failure (step index and plugin name) identifies the step that failed.
 *
 * <p>Also carries the position of the failed record within its batch (0-based, in wire order), so a KIP-467
 * produce error response can name the offending record. Control batches are never transformed and never fail a
 * record transform.</p>
 */
@SuppressFBWarnings("SE_BAD_FIELD") // the failure IS the payload of the exception; it is never serialized
final class FoldFailureException extends RuntimeException {

    private final StepFailure failure;
    private final int recordIndexInBatch;

    FoldFailureException(StepFailure failure, int recordIndexInBatch) {
        super("step '" + failure.pluginName() + "' (step " + failure.stepIndex() + ") failed: "
                + failure.cause().getMessage(), failure.cause());
        this.failure = failure;
        this.recordIndexInBatch = recordIndexInBatch;
    }

    /**
     * {@return the failure that survived the pipeline (never null)}
     */
    StepFailure failure() {
        return failure;
    }

    /**
     * {@return the position of the failed record within its batch, 0-based, in wire order}
     */
    int recordIndexInBatch() {
        return recordIndexInBatch;
    }
}
