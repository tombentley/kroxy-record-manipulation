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

import org.slf4j.Logger;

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

import static org.slf4j.LoggerFactory.getLogger;

/**
 * Builds the record-axis transform for one partition: the ordered fold of the configured steps over each record.
 *
 * <p>The pipeline is the concatenation of the steps of every matching manipulation, in configured order —
 * configured manipulation order first, and within each manipulation its configured step order. A step's
 * <em>pipeline index</em> is its 0-based position in that sequence; it is also the position reported on a
 * {@link StepFailure} manufactured at that step. For a single matching manipulation
 * (the common case) the pipeline index is simply the configured step index.</p>
 *
 * <p>Fold semantics:</p>
 * <ul>
 *   <li>while no failure is pending, {@code transform} is invoked; while a failure is pending,
 *       {@code transform} is <em>not</em> invoked — the step's {@code recover} is invoked instead (never both);</li>
 *   <li>a step throwing, completing exceptionally, or completing with {@code null} fails the record with a
 *       {@link StepFailure} attributed to that step (pipeline index + plugin name);</li>
 *   <li>an exception out of {@code recover} never displaces the standing failure: the first (earliest-origin)
 *       failure stands, with its origin attribution unchanged, and the secondary exception is logged;</li>
 *   <li>edits fold last-writer-wins via {@link RecordEdit#andThen(RecordEdit)}; an edit completing while a
 *       failure is standing — from {@code recover} — absorbs the failure and folds on top of the edits
 *       accumulated before it;</li>
 *   <li>a step emitting {@link RecordEdit#drop()} in an {@code INTO_CLUSTER} pipeline is rejected at the fold
 *       boundary and fails the record;</li>
 *   <li>a drop edit ends the pipeline: later steps are not invoked and the drop is honoured
 *       ({@code OUT_OF_CLUSTER}) or rejected ({@code INTO_CLUSTER});</li>
 *   <li>a failure absorbed rather than propagated — by a step whose {@code recover} completed normally, or by the
 *       terminal policy — is reported to the configured {@link FailureReporter} with the absorber's attribution
 *       (see {@link Absorption});</li>
 *   <li>a failure that survives every step is handled per the terminal error policy in effect for the failing
 *       step (its own manipulation's, or the filter-wide default when the attribution does not index the
 *       pipeline): {@code fail} and {@code respond} fail the partition — nothing partial is emitted;
 *       {@code passthrough} emits the record untouched; {@code drop} (fetch-direction only) excises it;</li>
 *   <li>the whole fold runs inside one engine transform, so it occupies one engine window slot per record, and
 *       the fold itself executes strictly sequentially per record.</li>
 * </ul>
 */
final class RecordFold {

    private RecordFold() {
        // utility class
    }

    /**
     * Who absorbed a failure that was standing: a pipeline step whose {@code recover} completed normally, or the
     * terminal error policy. {@link FailureReporter} implementations are handed one of these alongside the failure
     * so they can attribute the absorption to the absorber rather than to the failure's origin.
     *
     * <p>{@link #absorber()} is the absorber's <em>configured</em> name — the step's configured plugin name for
     * {@link ByStep}, or the policy's wire name ({@code passthrough}, {@code drop}) for {@link ByPolicy}. It is a
     * bounded vocabulary drawn from the configuration, never from record content.</p>
     */
    sealed interface Absorption permits Absorption.ByStep, Absorption.ByPolicy {

        /**
         * {@return the configured name of the absorber (never null nor empty)}
         */
        String absorber();

        /**
         * A step absorbed the failure: its {@code recover} completed with an edit while the failure was standing.
         * @param pipelineIndex the pipeline index of the absorbing step (its 0-based position in the flattened pipeline)
         * @param plugin the plugin name the absorbing step was configured with (never null nor empty)
         */
        record ByStep(int pipelineIndex, String plugin) implements Absorption {

            /**
             * Creates a {@code ByStep} absorption attribution.
             * @param pipelineIndex the pipeline index of the absorbing step
             * @param plugin the plugin name the absorbing step was configured with (never null nor empty)
             * @throws NullPointerException if {@code plugin} is null
             * @throws IllegalArgumentException if {@code plugin} is empty
             */
            public ByStep {
                Objects.requireNonNull(plugin, "plugin must not be null");
                if (plugin.isEmpty()) {
                    throw new IllegalArgumentException("plugin must not be empty");
                }
            }

            @Override
            public String absorber() {
                return plugin;
            }
        }

        /**
         * The terminal error policy absorbed the failure: {@code passthrough} (the record is emitted untouched)
         * or {@code drop} (the record is excised).
         * @param policy the terminal policy that absorbed it (never null)
         */
        record ByPolicy(ErrorPolicy policy) implements Absorption {

            /**
             * Creates a {@code ByPolicy} absorption attribution.
             * @param policy the terminal policy that absorbed it (never null)
             * @throws NullPointerException if {@code policy} is null
             */
            public ByPolicy {
                Objects.requireNonNull(policy, "policy must not be null");
            }

            @Override
            public String absorber() {
                return policy.policy().wire();
            }
        }
    }

    /**
     * Reports a record-scope failure that was absorbed rather than propagated: by a pipeline step whose
     * {@code recover} completed normally while the failure was standing ({@link Absorption.ByStep}), or by the
     * terminal error policy instead of propagated — {@code passthrough} (the record is emitted untouched) or
     * {@code drop} (the record is excised) ({@link Absorption.ByPolicy}).
     * Implementations are expected to log and count the absorption; the record itself is not their concern.
     */
    @FunctionalInterface
    interface FailureReporter {

        /**
         * A failure was absorbed.
         * @param failure the absorbed failure (never null)
         * @param absorption who absorbed it (never null)
         */
        void absorbed(StepFailure failure, Absorption absorption);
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
     * @param reporter notified when a failure is absorbed, by a step or by the terminal policy (never null)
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

        private static final Logger LOGGER = getLogger(RecordFold.class);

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

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; fail with a manufactured failure
        private void runStep(int index) {
            if (index >= steps.size()) {
                finish();
                return;
            }
            ConfiguredStep step = steps.get(index);
            StageInputImpl input = new StageInputImpl(batch, record, editAcc, topicName, partitionIndex, subject);
            StepFailure standing = failure;
            if (standing != null) {
                runRecovery(index, step, standing, input);
                return;
            }
            CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().transform(input);
            }
            catch (Throwable t) {
                stand(failureFor(t, index, step));
                runStep(index + 1);
                return;
            }
            if (stage == null) {
                stand(failureFor(new IllegalStateException("step returned a null stage"), index, step));
                runStep(index + 1);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                if (error != null) {
                    stand(failureFor(error, pipelineIndex, step));
                    runStep(pipelineIndex + 1);
                    return;
                }
                if (outcome == null) {
                    stand(failureFor(new IllegalStateException("step completed with a null outcome"), pipelineIndex, step));
                    runStep(pipelineIndex + 1);
                    return;
                }
                afterOutcome(outcome, pipelineIndex);
            });
        }

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; the standing failure stands
        private void runRecovery(int index, ConfiguredStep step, StepFailure standing, StageInputImpl input) {
            final CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().recover(standing, input);
            }
            catch (Throwable t) {
                secondary(t, index, step, standing);
                runStep(index + 1);
                return;
            }
            if (stage == null) {
                secondary(new IllegalStateException("recover returned a null stage"), index, step, standing);
                runStep(index + 1);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                if (error != null) {
                    // any exception out of recover — a TransformException or otherwise — never displaces the
                    // standing first-origin failure; it is logged and the failure stands, never re-attributed
                    secondary(unwrap(error), pipelineIndex, step, standing);
                    runStep(pipelineIndex + 1);
                    return;
                }
                if (outcome == null) {
                    secondary(new IllegalStateException("recover completed with a null outcome"), pipelineIndex, step, standing);
                    runStep(pipelineIndex + 1);
                    return;
                }
                afterOutcome(outcome, pipelineIndex);
            });
        }

        private void secondary(Throwable t, int index, ConfiguredStep step, StepFailure standing) {
            LOGGER.atWarn()
                    .addKeyValue("topic", topicName)
                    .addKeyValue("partition", partitionIndex)
                    .addKeyValue("recoverStepIndex", index)
                    .addKeyValue("plugin", step.plugin())
                    .addKeyValue("standingStepIndex", standing.stepIndex())
                    .addKeyValue("standingPlugin", standing.pluginName())
                    .setCause(t)
                    .log("Step recover failed; the standing failure stands and is not attributed to this step");
        }

        /**
         * Stands a manufactured failure: the first (earliest-origin) failure stands; later candidates are
         * discarded. Failure candidates never travel as outcomes, so this is the only place a failure stands.
         */
        private void stand(StepFailure candidate) {
            if (failure == null) {
                failure = candidate;
            }
            else {
                LOGGER.atWarn()
                        .addKeyValue("topic", topicName)
                        .addKeyValue("partition", partitionIndex)
                        .addKeyValue("standingStepIndex", failure.stepIndex())
                        .addKeyValue("standingPlugin", failure.pluginName())
                        .addKeyValue("discardedStepIndex", candidate.stepIndex())
                        .addKeyValue("discardedPlugin", candidate.pluginName())
                        .log("A secondary failure was manufactured while one was standing; the standing failure stands");
            }
        }

        private void afterOutcome(StepOutcome outcome, int index) {
            // the drop rule: dropping is a fetch-side operation; a produce-side drop is rejected here, at the
            // fold boundary, and fails the record (the first-origin failure stands when one is already standing)
            if (outcome instanceof StepEdit edit && edit.edit().isDrop() && direction == Direction.INTO_CLUSTER) {
                ConfiguredStep step = steps.get(index);
                stand(new StepFailure(new PermanentTransformException(
                        "step '" + step.plugin() + "' attempted to drop a record in an INTO_CLUSTER manipulation; dropping is only supported for OUT_OF_CLUSTER"),
                        index, step.plugin()));
                runStep(index + 1);
                return;
            }
            if (outcome instanceof StepEdit edit) {
                editAcc = editAcc.andThen(edit.edit());
                StepFailure absorbed = failure;
                failure = null; // an edit completing while a failure is standing absorbs it
                if (absorbed != null) {
                    // the outcome necessarily came from recover (transform is not invoked while a failure is
                    // standing), so the absorbing step is this one
                    reporter.absorbed(absorbed, new Absorption.ByStep(index, steps.get(index).plugin()));
                }
                if (edit.edit().isDrop()) {
                    // a drop ends the pipeline: the record is decided; no later step is invoked
                    finish();
                    return;
                }
                runStep(index + 1);
                return;
            }
            // StepOutcome is sealed over StepEdit; an outcome that is not one is unrecoverable machinery damage
            stand(failureFor(new IllegalStateException("step completed with an unclassifiable outcome: " + outcome), index, steps.get(index)));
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
                    reporter.absorbed(surviving, new Absorption.ByPolicy(policy));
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
                    reporter.absorbed(surviving, new Absorption.ByPolicy(policy));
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
