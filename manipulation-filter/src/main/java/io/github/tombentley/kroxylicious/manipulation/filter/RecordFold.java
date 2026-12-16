/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;

import io.micrometer.core.instrument.Counter;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the record-axis transform for one partition: the ordered fold of the configured steps over each record.
 *
 * <p>The pipeline is the concatenation of the steps of every matching manipulation, in configured order —
 * configured manipulation order first, and within each manipulation its configured step order. A step's
 * <em>pipeline index</em> is its 0-based position in that sequence; it is also the position reported on a
 * {@link StepFailure} manufactured or raised at that step — including one returned by the step itself, whose
 * own index and plugin name are replaced with the step's real attribution (a pass-through that returns the
 * incoming failure instance unchanged keeps the original attribution). For a single matching manipulation
 * (the common case) the pipeline index is simply the configured step index.</p>
 *
 * <p>Fold semantics:</p>
 * <ul>
 *   <li>every step always executes, even after an earlier failure — a step that does not absorb failures returns
 *       an incoming {@link StepFailure} unchanged;</li>
 *   <li>a step throwing, completing exceptionally, or completing with {@code null} fails the record with a
 *       {@link StepFailure} attributed to that step (pipeline index + plugin name);</li>
 *   <li>edits fold last-writer-wins via {@link RecordEdit#andThen(RecordEdit)}; a step returning
 *       {@link StepEdit} after an earlier failure absorbs it;</li>
 *   <li>the first (earliest-origin) failure stands; later failures do not displace it;</li>
 *   <li>a step emitting {@link RecordEdit#drop()} in an {@code INTO_CLUSTER} pipeline is rejected at the fold
 *       boundary and fails the record;</li>
 *   <li>a failure that survives every step is handled per the terminal error policy in effect for the failing
 *       step (its own manipulation's, or the filter-wide default when the attribution does not index the
 *       pipeline): {@code fail} and {@code respond} fail the partition — nothing partial is emitted;
 *       {@code passthrough} emits the record untouched; {@code drop} (fetch-direction only) excises it.
 *       Absorbed failures are reported to the configured {@link FailureReporter};</li>
 *   <li>the whole fold runs inside one engine transform, so it occupies one engine window slot per record, and
 *       the fold itself executes strictly sequentially per record.</li>
 * </ul>
 */
final class RecordFold {

    private RecordFold() {
        // utility class
    }

    /**
     * Reports a record-scope failure that was absorbed by the terminal error policy rather than propagated:
     * {@code passthrough} (the record is emitted untouched) or {@code drop} (the record is excised).
     * Implementations are expected to log and count the absorption; the record itself is not their concern.
     */
    @FunctionalInterface
    interface FailureReporter {

        /**
         * A failure was absorbed by the given policy.
         * @param failure the surviving failure (never null)
         * @param policy the terminal policy that absorbed it (never null)
         */
        void absorbed(StepFailure failure, ErrorPolicy policy);
    }

    /**
     * Resolves the terminal policy for a surviving failure: the policy of the manipulation the failing step was
     * configured in, or {@code fallback} when the failure's attribution does not index the pipeline.
     * @param steps the flattened pipeline the fold ran (never null)
     * @param failure the surviving failure (never null)
     * @param fallback used when the failure's step index does not index the pipeline (never null)
     * @return the policy in effect for the failing step
     */
    static ErrorPolicy policyOf(List<ConfiguredStep> steps, StepFailure failure, ErrorPolicy fallback) {
        int index = failure.stepIndex();
        return index < steps.size() ? steps.get(index).errorPolicy() : fallback;
    }

    /**
     * Creates the engine record transform for a pipeline.
     * @param steps the pipeline steps, in application order (never null)
     * @param direction the direction of the flow the pipeline runs in; controls the drop rule (never null)
     * @param executor the assembly executor; completions of plugin stages are marshalled onto it (never null)
     * @param recordsMeter incremented once per record, before the pipeline runs (never null)
     * @param defaultPolicy the filter-wide error policy, used for failures whose attribution does not index
     *                      the pipeline (never null)
     * @param reporter notified when the terminal policy absorbs a surviving failure (never null)
     * @param topicName the resolved name of the topic the partition belongs to; visible to steps as
     *                  {@link StageInput#topic()} (never null)
     * @param partitionIndex the partition's index within the topic, exactly as carried by the message;
     *                       visible to steps as {@link StageInput#partition()}
     * @param subject the subject of the client on whose behalf the records are being processed;
     *                visible to steps as {@link StageInput#subject()} (never null; anonymous for anonymous clients)
     * @return the engine transform (never null)
     */
    static io.github.tombentley.kroxylicious.manipulation.records.RecordEditor create(List<ConfiguredStep> steps,
                                                                                      Direction direction,
                                                                                      Executor executor,
                                                                                      Counter recordsMeter,
                                                                                      ErrorPolicy defaultPolicy,
                                                                                      FailureReporter reporter,
                                                                                      String topicName,
                                                                                      int partitionIndex,
                                                                                      Subject subject) {
        List<ConfiguredStep> pipeline = List.copyOf(steps);
        Objects.requireNonNull(direction, "direction must not be null");
        Objects.requireNonNull(executor, "executor must not be null");
        Objects.requireNonNull(recordsMeter, "recordsMeter must not be null");
        Objects.requireNonNull(defaultPolicy, "defaultPolicy must not be null");
        Objects.requireNonNull(reporter, "reporter must not be null");
        Objects.requireNonNull(topicName, "topicName must not be null");
        Objects.requireNonNull(subject, "subject must not be null");

        return (batch, record) -> {
            recordsMeter.increment();
            if (pipeline.isEmpty()) {
                return CompletableFuture.completedFuture(RecordEdit.keep());
            }
            return new Fold(pipeline, direction, executor, batch, record, defaultPolicy, reporter,
                    topicName, partitionIndex, subject).run();
        };
    }

    private static final class Fold {

        private final List<ConfiguredStep> steps;
        private final Direction direction;
        private final Executor executor;
        private final BatchView batch;
        private final RecordView record;
        private final ErrorPolicy defaultPolicy;
        private final FailureReporter reporter;
        private final String topicName;
        private final int partitionIndex;
        private final Subject subject;
        private final CompletableFuture<RecordEdit> result = new CompletableFuture<>();

        private RecordEdit editAcc = RecordEdit.keep();
        private @Nullable StepFailure failure = null;

        private Fold(List<ConfiguredStep> steps, Direction direction, Executor executor, BatchView batch, RecordView record,
                     ErrorPolicy defaultPolicy, FailureReporter reporter,
                     String topicName, int partitionIndex, Subject subject) {
            this.steps = steps;
            this.direction = direction;
            this.executor = executor;
            this.batch = batch;
            this.record = record;
            this.defaultPolicy = defaultPolicy;
            this.reporter = reporter;
            this.topicName = topicName;
            this.partitionIndex = partitionIndex;
            this.subject = subject;
        }

        private CompletionStage<RecordEdit> run() {
            runStep(0);
            return result;
        }

        private StepOutcome pending() {
            return failure != null ? failure : new StepEdit(editAcc);
        }

        private void runStep(int index) {
            if (index >= steps.size()) {
                finish();
                return;
            }
            ConfiguredStep step = steps.get(index);
            StageInputImpl input = new StageInputImpl(batch, record, pending(), topicName, partitionIndex, subject);
            StepOutcome immediate = null;
            CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().transform(input);
            }
            catch (Throwable t) {
                immediate = failureFor(t, index, step);
                stage = null;
            }
            if (immediate != null) {
                afterOutcome(immediate, index);
                return;
            }
            if (stage == null) {
                afterOutcome(failureFor(new IllegalStateException("step returned a null stage"), index, step), index);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                StepOutcome resolved;
                if (error != null) {
                    resolved = failureFor(error, pipelineIndex, step);
                }
                else if (outcome == null) {
                    resolved = failureFor(new IllegalStateException("step completed with a null outcome"), pipelineIndex, step);
                }
                else {
                    resolved = outcome;
                }
                afterOutcome(resolved, pipelineIndex);
            });
        }

        private void afterOutcome(StepOutcome outcome, int index) {
            // the drop rule: dropping is a fetch-side operation; a produce-side drop is rejected here, at the
            // fold boundary, and fails the record
            if (outcome instanceof StepEdit edit && edit.edit().isDrop() && direction == Direction.INTO_CLUSTER) {
                ConfiguredStep step = steps.get(index);
                outcome = new StepFailure(new PermanentTransformException(
                        "step '" + step.plugin() + "' attempted to drop a record in an INTO_CLUSTER manipulation; dropping is only supported for OUT_OF_CLUSTER"),
                        index, step.plugin());
            }
            switch (outcome) {
                case StepEdit edit -> {
                    editAcc = editAcc.andThen(edit.edit());
                    failure = null; // a step returning an edit absorbs an earlier failure
                }
                case StepFailure f -> {
                    if (failure == null || f != failure) {
                        // Self-reported, not passed through: the step supplied the attribution itself, but it cannot
                        // know its position in this pipeline — trust it to neither index nor name the failure.
                        // (A pass-through returns the incoming instance itself, and keeps the original attribution.)
                        ConfiguredStep step = steps.get(index);
                        f = new StepFailure(f.cause(), index, step.plugin());
                    }
                    if (failure == null) {
                        failure = f; // the earliest-origin failure stands
                    }
                }
            }
            runStep(index + 1);
        }

        private void finish() {
            StepFailure surviving = failure;
            if (surviving == null) {
                result.complete(editAcc);
                return;
            }
            ErrorPolicy policy = policyOf(steps, surviving, defaultPolicy);
            switch (policy.policy()) {
                case PASSTHROUGH -> {
                    reporter.absorbed(surviving, policy);
                    // the record goes on the wire untouched, keeping the pristine splice path; the partial edits
                    // accumulated before the failure are discarded with the rest of the failed manipulation
                    result.complete(RecordEdit.keep());
                }
                case DROP -> {
                    if (direction == Direction.INTO_CLUSTER) {
                        // a drop policy for a produce flow is rejected at startup; never honour one here
                        result.completeExceptionally(failureException(surviving));
                        return;
                    }
                    reporter.absorbed(surviving, policy);
                    result.complete(RecordEdit.drop());
                }
                case FAIL, RESPOND -> result.completeExceptionally(failureException(surviving));
            }
        }

        private FoldFailureException failureException(StepFailure failure) {
            // the fold always knows which batch and record failed; engine-internal failures do not route through here
            return new FoldFailureException(failure, recordIndexInBatch());
        }

        private int recordIndexInBatch() {
            // KIP-467's recordErrors name the position of the offending record within its batch. Compute it on
            // the failure path only: offsets strictly increase within a batch, so matching the record by offset
            // finds its wire position. (Matches the broker's zipWithIndex validation semantics for valid batches.)
            int index = 0;
            for (RecordView view : batch.records()) {
                if (view.offset() == record.offset()) {
                    return index;
                }
                index++;
            }
            // unreachable for a record that came out of this batch; fall back to the offset delta
            return Math.max(0, (int) (record.offset() - batch.baseOffset()));
        }

        private StepFailure failureFor(Throwable error, int index, ConfiguredStep step) {
            Throwable cause = unwrap(error);
            TransformException exception = cause instanceof TransformException transformException
                    ? transformException
                    : new PermanentTransformException("step '" + step.plugin() + "' failed: " + cause, cause);
            return new StepFailure(exception, index, step.plugin());
        }

        private CompletionStage<StepOutcome> marshal(CompletionStage<StepOutcome> stage) {
            try {
                if (stage.toCompletableFuture().isDone()) {
                    // already complete: stay on the calling (assembly) thread
                    return stage;
                }
            }
            catch (UnsupportedOperationException notBackedByCompletableFuture) {
                // marshal conservatively through the executor below
            }
            return stage.whenCompleteAsync((outcome, error) -> {
                // no-op: hop only, so the callback that consumes the outcome runs on the assembly executor
            }, executor);
        }

        private static Throwable unwrap(Throwable error) {
            Throwable t = error;
            while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
                t = t.getCause();
            }
            return t;
        }
    }
}
