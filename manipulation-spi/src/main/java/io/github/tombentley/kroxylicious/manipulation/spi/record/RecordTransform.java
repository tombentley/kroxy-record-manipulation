/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.concurrent.CompletionStage;

/**
 * Applies one step to one record. Steps are applied to every record, in the order they are configured, and each
 * step sees the outcome of the steps before it.
 *
 * <p>Invoked once per record, sequentially with respect to the other steps for the same record — each step is
 * its own invocation, so a step never overlaps with another step for the same record. Steps for different records
 * may be invoked concurrently (a bounded number at a time), so implementations must be thread-safe and must not
 * keep per-record state on the instance.</p>
 *
 * <p>The returned stage may be completed on any thread; completions are transferred to the calling flow's
 * assembly thread before the next step is invoked. Do not block: if the work is slow or asynchronous, do it on
 * your own executor and complete the stage when it finishes. Returning {@code null} fails the record. A step that
 * has nothing to do returns a completed stage carrying a {@link StepEdit} of {@code RecordEdit.keep()}. A step that
 * does not absorb failures returns an incoming {@link StepFailure} unchanged; a step that cannot proceed throws, or
 * fails the returned stage exceptionally — the enclosing machinery attributes the failure to this step.</p>
 */
@FunctionalInterface
public interface RecordTransform {

    /**
     * Applies this step to the given record.
     * @param input the record, its batch, and the outcome of the steps before this one (never null)
     * @return a stage completing with this step's outcome (never null)
     */
    CompletionStage<StepOutcome> transform(StageInput input);
}
