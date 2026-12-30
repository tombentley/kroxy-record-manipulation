/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.ArrayList;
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

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;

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
 * <p>Each matching manipulation is an implicit <em>block</em>: the pipeline is a sequence of blocks in
 * configured order, and the block boundaries are known to the fold. Failure semantics are block-scoped:</p>
 * <ul>
 *   <li>a failure inside a block skips the remainder of <em>that block</em> only — every step of the failing
 *       manipulation gets {@code recover} called (the default re-throws, leaving the failure standing) and
 *       {@code transform} is never invoked for them; later manipulations' steps are not affected until this
 *       block resolves its failure;</li>
 *   <li>an in-block absorber (a configured {@code OnError} step) recovers as usual, the block continues to its
 *       remaining steps, and — the failure resolved — the next block runs normally;</li>
 *   <li>at the block's end, an unabsorbed failure falls to the block's catch — the manipulation's own
 *       {@code onError:} policy, with block scope. {@code fail} and {@code respond} fail the partition
 *       (nothing partial is emitted); {@code drop} (fetch direction only) excises the record; and
 *       {@code passthrough} discards <em>this block's</em> edits only — the block contributes nothing to the
 *       record, exactly the legacy ("nothing partial from a failed manipulation reaches the wire") meaning —
 *       and the pipeline proceeds to the next block on the record as of the block's start;</li>
 *   <li>attribution keeps the pipeline-global pipeline index, so the KIP-467 {@code batchIndex}, the
 *       configured-order step attribution and the metrics are unaffected by the block structure;</li>
 *   <li>for a single matching manipulation the block is the whole pipeline and {@code passthrough} is — as
 *       ever — today's {@code passthrough}.</li>
 * </ul>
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
 *   <li>a failure absorbed rather than propagated — by a step whose {@code recover} completed normally, by a
 *       block's {@code passthrough} or {@code drop} catch — is reported to the configured {@link FailureReporter}
 *       with the absorber's attribution (see {@link Absorption});</li>
 *   <li>a failure that survives a block is handled per the block's catch — the error policy of the
 *       manipulation the failing step was configured in (each step carries its manipulation's effective
 *       policy; or the filter-wide default when the attribution does not index the pipeline, as before);</li>
 *   <li>the whole fold runs inside one engine transform, so it occupies one engine window slot per record, and
 *       the fold itself executes strictly sequentially per record.</li>
 * </ul>
 */
final class RecordFold {

    private RecordFold() {
        // utility class
    }

    /**
     * One manipulation's block: the record-axis steps of one configured manipulation, in configured order.
     * The matched set forms a sequence of blocks in configured order; the fold flattens them into the pipeline,
     * assigning pipeline indices across block boundaries.
     *
     * <p>A block with no steps is permitted and contributes nothing to the record.</p>
     *
     * <p>Each step carries its manipulation's effective error policy ({@link ConfiguredStep#errorPolicy()}); the
     * block's catch applies the failing step's policy — in production every step of a block carries the same
     * one, the manipulation's own {@code onError:} or the filter-wide default it inherits.</p>
     * @param steps the block's steps, in application order (never null; may be empty)
     */
    record Block(List<ConfiguredStep> steps) {

        /**
         * Creates a block.
         * @param steps the block's steps, in application order (never null; may be empty)
         * @throws NullPointerException if {@code steps} is null
         */
        public Block {
            Objects.requireNonNull(steps, "steps must not be null");
            steps = List.copyOf(steps);
        }
    }

    /** A non-empty block's range in the flattened pipeline: {@code start} (inclusive) to {@code end} (exclusive). */
    private record Range(int start, int end) {}

    /**
     * Who absorbed a failure that was standing: a pipeline step whose {@code recover} completed normally, or a
     * block's {@code onError} policy. {@link FailureReporter} implementations are handed one of these alongside
     * the failure so they can attribute the absorption to the absorber rather than to the failure's origin.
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
         * The block's {@code onError} policy absorbed the failure: {@code passthrough} (the record proceeds to the
         * next block without this manipulation's contribution) or {@code drop} (the record is excised).
         * @param policy the policy that absorbed it — the failing step's effective policy (never null)
         */
        record ByPolicy(ErrorPolicy policy) implements Absorption {

            /**
             * Creates a {@code ByPolicy} absorption attribution.
             * @param policy the policy that absorbed it — the failing step's effective policy (never null)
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
     * {@code recover} completed normally while the failure was standing ({@link Absorption.ByStep}), or by a
     * block's {@code onError} policy at the block's end instead of propagated — {@code passthrough} (this
     * manipulation contributes nothing to the record) or {@code drop} (the record is excised)
     * ({@link Absorption.ByPolicy}). A record whose manipulations fail in more than one block is reported
     * once per failed block.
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
     * Resolves the policy in effect for a failure: the policy of the manipulation the failing step was
     * configured in, or {@code fallback} when the failure's attribution does not index the pipeline.
     * This is also the policy a block's catch applies when the failing step was configured in the block.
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
     * @param blocks the blocks of the pipeline — one per matching manipulation, in configured order (never null);
     *               the pipeline is the concatenation of the blocks' steps, and the block boundaries are known
     *               to the fold (an unabsorbed failure falls to the failing step's block's catch)
     * @param direction the direction of the flow the pipeline runs in; controls the drop rule (never null)
     * @param executor the assembly executor; completions of plugin stages are marshalled onto it (never null)
     * @param recordsMeter incremented once per record, before the pipeline runs (never null)
     * @param defaultPolicy the filter-wide error policy, used for failures whose attribution does not index
     *                      the pipeline (never null)
     * @param reporter notified when a failure is absorbed, by a step or by a block's policy (never null)
     * @param topicName the resolved name of the topic the partition belongs to; visible to steps as
     *                  {@link StepInput#topic()} (never null)
     * @param partitionIndex the partition's index within the topic, exactly as carried by the message;
     *                       visible to steps as {@link StepInput#partition()}
     * @param subject the subject of the client on whose behalf the records are being processed;
     *                visible to steps as {@link StepInput#subject()} (never null; anonymous for anonymous clients)
     * @return the engine transform (never null)
     */
    static io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordEditor create(List<Block> blocks,
                                                                                            Direction direction,
                                                                                            Executor executor,
                                                                                            Counter recordsMeter,
                                                                                            ErrorPolicy defaultPolicy,
                                                                                            FailureReporter reporter,
                                                                                            String topicName,
                                                                                            int partitionIndex,
                                                                                            Subject subject) {
        Objects.requireNonNull(blocks, "blocks must not be null");
        // flatten the blocks into the pipeline, remembering each non-empty block's range in it (blocks with no
        // steps contribute nothing and no boundary); the pipeline index is the flat position
        List<ConfiguredStep> pipeline = new ArrayList<>();
        List<Range> ranges = new ArrayList<>();
        for (Block block : blocks) {
            Objects.requireNonNull(block, "blocks must not contain null");
            if (block.steps().isEmpty()) {
                continue;
            }
            ranges.add(new Range(pipeline.size(), pipeline.size() + block.steps().size()));
            pipeline.addAll(block.steps());
        }
        List<ConfiguredStep> flattened = List.copyOf(pipeline);
        List<Range> blockRanges = List.copyOf(ranges);
        Objects.requireNonNull(direction, "direction must not be null");
        Objects.requireNonNull(executor, "executor must not be null");
        Objects.requireNonNull(recordsMeter, "recordsMeter must not be null");
        Objects.requireNonNull(defaultPolicy, "defaultPolicy must not be null");
        Objects.requireNonNull(reporter, "reporter must not be null");
        Objects.requireNonNull(topicName, "topicName must not be null");
        Objects.requireNonNull(subject, "subject must not be null");

        return (batch, record) -> {
            recordsMeter.increment();
            if (flattened.isEmpty()) {
                return CompletableFuture.completedFuture(RecordEdit.keep());
            }
            return new Fold(flattened, blockRanges, direction, executor, batch, record, defaultPolicy, reporter,
                    topicName, partitionIndex, subject).run();
        };
    }

    private static final class Fold {

        private static final Logger LOGGER = getLogger(RecordFold.class);

        private final List<ConfiguredStep> steps;
        private final List<Range> ranges;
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
        private RecordEdit checkpoint = RecordEdit.keep();
        private @Nullable StepFailure failure = null;

        private Fold(List<ConfiguredStep> steps, List<Range> ranges, Direction direction, Executor executor, BatchView batch, RecordView record,
                     ErrorPolicy defaultPolicy, FailureReporter reporter,
                     String topicName, int partitionIndex, Subject subject) {
            this.steps = steps;
            this.ranges = ranges;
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
            runBlock(0);
            return result;
        }

        private void runBlock(int blockIndex) {
            if (blockIndex >= ranges.size()) {
                finish();
                return;
            }
            // a block starts on the record as of every prior block's edits; its passthrough catch falls back to this
            checkpoint = editAcc;
            runStep(ranges.get(blockIndex).start(), blockIndex);
        }

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; fail with a manufactured failure
        private void runStep(int index, int blockIndex) {
            if (index >= ranges.get(blockIndex).end()) {
                closeBlock(blockIndex);
                return;
            }
            ConfiguredStep step = steps.get(index);
            StepInputImpl input = new StepInputImpl(batch, record, editAcc, topicName, partitionIndex, subject);
            StepFailure standing = failure;
            if (standing != null) {
                runRecovery(index, blockIndex, step, standing, input);
                return;
            }
            CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().transform(input);
            }
            catch (Throwable t) {
                stand(failureFor(t, index, step));
                runStep(index + 1, blockIndex);
                return;
            }
            if (stage == null) {
                stand(failureFor(new IllegalStateException("step returned a null stage"), index, step));
                runStep(index + 1, blockIndex);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                if (error != null) {
                    stand(failureFor(error, pipelineIndex, step));
                    runStep(pipelineIndex + 1, blockIndex);
                    return;
                }
                if (outcome == null) {
                    stand(failureFor(new IllegalStateException("step completed with a null outcome"), pipelineIndex, step));
                    runStep(pipelineIndex + 1, blockIndex);
                    return;
                }
                afterOutcome(outcome, pipelineIndex, blockIndex);
            });
        }

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; the standing failure stands
        private void runRecovery(int index, int blockIndex, ConfiguredStep step, StepFailure standing, StepInputImpl input) {
            final CompletionStage<StepOutcome> stage;
            try {
                stage = step.transform().recover(standing, input);
            }
            catch (Throwable t) {
                secondary(t, index, step, standing);
                runStep(index + 1, blockIndex);
                return;
            }
            if (stage == null) {
                secondary(new IllegalStateException("recover returned a null stage"), index, step, standing);
                runStep(index + 1, blockIndex);
                return;
            }
            int pipelineIndex = index;
            marshal(stage).whenComplete((outcome, error) -> {
                if (error != null) {
                    // any exception out of recover — a TransformException or otherwise — never displaces the
                    // standing first-origin failure; it is logged and the failure stands, never re-attributed
                    secondary(unwrap(error), pipelineIndex, step, standing);
                    runStep(pipelineIndex + 1, blockIndex);
                    return;
                }
                if (outcome == null) {
                    secondary(new IllegalStateException("recover completed with a null outcome"), pipelineIndex, step, standing);
                    runStep(pipelineIndex + 1, blockIndex);
                    return;
                }
                afterOutcome(outcome, pipelineIndex, blockIndex);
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

        private void afterOutcome(StepOutcome outcome, int index, int blockIndex) {
            // the drop rule: dropping is a fetch-side operation; a produce-side drop is rejected here, at the
            // fold boundary, and fails the record (the first-origin failure stands when one is already standing)
            if (outcome instanceof StepEdit edit && edit.edit().isDrop() && direction == Direction.INTO_CLUSTER) {
                ConfiguredStep step = steps.get(index);
                stand(new StepFailure(new PermanentTransformException(
                        "step '" + step.plugin() + "' attempted to drop a record in an INTO_CLUSTER manipulation; dropping is only supported for OUT_OF_CLUSTER"),
                        index, step.plugin()));
                runStep(index + 1, blockIndex);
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
                runStep(index + 1, blockIndex);
                return;
            }
            // StepOutcome is sealed over StepEdit; an outcome that is not one is unrecoverable machinery damage
            stand(failureFor(new IllegalStateException("step completed with an unclassifiable outcome: " + outcome), index, steps.get(index)));
            runStep(index + 1, blockIndex);
        }

        /**
         * The block's catch: an unabsorbed failure that survived every step of the block is handled per the
         * failing step's effective policy — its own manipulation's {@code onError:}, or the filter-wide default it
         * inherits (each step carries the policy; the attribution always indexes the pipeline).
         * <ul>
         *   <li>{@code passthrough}: this block contributes nothing — its edits are discarded (the record falls
         *       back to the checkpoint taken at the block's start) and the pipeline proceeds to the next block;</li>
         *   <li>{@code drop}: the record is excised (fetch direction only; produce-side is completeExceptionally,
         *       a drop policy on produce being rejected at startup);</li>
         *   <li>{@code fail} and {@code respond}: the partition fails — nothing partial is emitted.</li>
         * </ul>
         */
        private void closeBlock(int blockIndex) {
            StepFailure surviving = failure;
            if (surviving == null) {
                runBlock(blockIndex + 1);
                return;
            }
            ErrorPolicy policy = policyOf(steps, surviving, defaultPolicy);
            switch (policy.policy()) {
                case PASSTHROUGH -> {
                    reporter.absorbed(surviving, new Absorption.ByPolicy(policy));
                    // this manipulation contributes nothing: its edits are discarded with the failed block;
                    // earlier blocks' edits stand; the remaining blocks proceed on the checkpointed record
                    editAcc = checkpoint;
                    failure = null;
                    runBlock(blockIndex + 1);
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

        private void finish() {
            StepFailure surviving = failure;
            if (surviving != null) {
                // unreachable: every block resolves a standing failure at its end; if one is standing here the
                // machinery was bypassed, so fail closed on the surviving failure rather than emit anything
                LOGGER.atError()
                        .addKeyValue("topic", topicName)
                        .addKeyValue("partition", partitionIndex)
                        .addKeyValue("stepIndex", surviving.stepIndex())
                        .addKeyValue("plugin", surviving.pluginName())
                        .log("A failure survived every block boundary; failing the record rather than emitting anything");
                result.completeExceptionally(failureException(surviving));
                return;
            }
            result.complete(editAcc);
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
