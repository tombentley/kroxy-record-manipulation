/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Applies one step to one record. While no failure is pending, {@link #transform(StageInput)} is invoked for
 * every record, sequentially with respect to the other steps for the same record, in the configured order.
 * While a failure is pending a step's {@link #recover(StepFailure, StageInput)} is invoked instead —
 * {@code transform} is not called.
 *
 * <p>Steps for different records may be invoked concurrently (a bounded number at a time), so implementations
 * must be thread-safe and must not keep per-record state on the instance.</p>
 *
 * <p>The returned stages may be completed on any thread; completions are transferred to the calling flow's
 * assembly thread before the next step is invoked. Do not block: if the work is slow or asynchronous, do it on
 * your own executor and complete the stage when it finishes. Returning {@code null} fails the record.</p>
 *
 * <p>Failure is signalled, on either method, by throwing or by completing the stage exceptionally — never by
 * returning a failure value. The machinery unwraps the exception, classifies it (a {@code TemporaryTransformException}
 * keeps the temporary case; any other type is permanent), manufactures a {@link StepFailure} attributed to this
 * step, and carries it forward. The failure is visible to a step only as the argument of its own {@code recover}:
 * a step that does not override {@code recover} cannot see, attribute or erase a failure.</p>
 *
 * <p>The first (earliest-origin) failure stands. An exception out of {@code recover} does not displace the
 * standing failure; it is logged and the failure stands, with its origin attribution unchanged.</p>
 */
@FunctionalInterface
public interface RecordTransform {

    /**
     * Applies this step to the given record. Invoked only when no failure is pending; the input is always
     * edit-shaped — {@link StageInput#resolved()} resolves the record with the accumulated edits applied.
     *
     * @param input the record, its batch, and the edits of the steps before this one (never null)
     * @return a stage completing with this step's outcome (never null)
     */
    CompletionStage<StepOutcome> transform(StageInput input);

    /**
     * Applies this step to a record that carries a pending failure: the record could not be processed by an
     * earlier step. {@code transform} is not called while a failure is pending — this method is the only path
     * by which a step sees a failure, and it is opt-in.
     *
     * <p>The input carries the edits accumulated before the failure — the degrade path sees the partially-built
     * record. To absorb the failure, complete normally with a {@link StepEdit}: your edit is folded on top of
     * the accumulated edits, the failure is absorbed, and the pipeline continues. Your absorption attribution is
     * reported to the configured failure reporting.</p>
     *
     * <p>The default completes exceptionally with the failure's cause: the failure stands, with its origin
     * attribution unchanged, and the pipeline continues without this step contributing anything.</p>
     *
     * @param failure the pending failure (never null)
     * @param input the record, its batch, and the edits accumulated before the failure (never null)
     * @return a stage completing with this step's outcome (never null)
     */
    default CompletionStage<StepOutcome> recover(StepFailure failure, StageInput input) {
        return CompletableFuture.failedStage(failure.cause());
    }
}
