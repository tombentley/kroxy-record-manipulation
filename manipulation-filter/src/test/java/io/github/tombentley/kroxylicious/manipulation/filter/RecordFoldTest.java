/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Records;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.BatchTransform;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordFrames;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.TransformOptions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Fold semantics, driven through the records engine: ordering, composition, failure propagation and attribution,
 * the drop rule, the absorber rule, and the per-record sequentiality of the fold. Steps are synthetic inline
 * transforms — plugin resolution and startup behaviour are covered by {@code RecordManipulationTest} and
 * {@code ApplyToTest}.
 */
class RecordFoldTest {

    private static final String TOPIC = "test-topic";
    private static final int PARTITION = 7;
    private static final Subject SUBJECT = Subject.anonymous();

    private static final Executor INLINE = Runnable::run;
    private static final Direction INTO_CLUSTER = Direction.INTO_CLUSTER;
    private static final Direction OUT_OF_CLUSTER = Direction.OUT_OF_CLUSTER;
    private static final ErrorPolicy FAIL = new ErrorPolicy(ErrorPolicy.Policy.FAIL);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    private static MemoryRecords oneRecordBatch() {
        return MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8)));
    }

    private Counter recordsMeter() {
        return Counter.builder("test.fold.records").register(registry);
    }

    private record Absorbed(StepFailure failure, RecordFold.Absorption absorption) {}

    private MemoryRecords run(List<ConfiguredStep> steps, Direction direction, MemoryRecords input) {
        return runBlocks(List.of(new RecordFold.Block(steps)), direction, input);
    }

    private MemoryRecords runBlocks(List<RecordFold.Block> blocks, Direction direction, MemoryRecords input) {
        return runBlocks(blocks, direction, input, FAIL, (failure, absorption) -> {
        });
    }

    private MemoryRecords run(List<ConfiguredStep> steps, Direction direction, MemoryRecords input,
                              ErrorPolicy defaultPolicy, RecordFold.FailureReporter reporter) {
        return runBlocks(List.of(new RecordFold.Block(steps)), direction, input, defaultPolicy, reporter);
    }

    private MemoryRecords runBlocks(List<RecordFold.Block> blocks, Direction direction, MemoryRecords input,
                                    ErrorPolicy defaultPolicy, RecordFold.FailureReporter reporter) {
        TransformOptions options = TransformOptions.builder()
                .executor(INLINE)
                .windowSize(50)
                .build();
        ByteBufferOutputStream out = newBuffer();
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input)
                .applyAsync(BatchTransform.keep(), RecordFold.create(blocks, direction, INLINE, recordsMeter(), defaultPolicy, reporter, TOPIC, PARTITION, SUBJECT), out,
                        options);
        try {
            return stage.toCompletableFuture().join();
        }
        catch (CompletionException e) {
            // surface the failure itself, not the wrapper, to keep assertions on attribution direct
            if (e.getCause() instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw e;
        }
    }

    private static ByteBufferOutputStream newBuffer() {
        return new ByteBufferOutputStream(256);
    }

    /** One block per inner list, in block order, for the block-scoped tests. */
    private static List<RecordFold.Block> blocksOf(List<ConfiguredStep>... blocks) {
        return java.util.Arrays.stream(blocks).map(RecordFold.Block::new).toList();
    }

    private static ConfiguredStep step(String plugin, io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform transform) {
        return new ConfiguredStep(plugin, transform, FAIL);
    }

    private static ConfiguredStep step(String plugin, io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform transform, ErrorPolicy policy) {
        return new ConfiguredStep(plugin, transform, policy);
    }

    private static CompletionStage<StepOutcome> keep() {
        return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
    }

    private static CompletionStage<StepOutcome> outcome(StepOutcome outcome) {
        return CompletableFuture.completedFuture(outcome);
    }

    /** A step whose transform keeps the record but whose recover absorbs any failure with the given edit. */
    private static RecordTransform absorber(RecordEdit substitution) {
        return new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                return outcome(edit(substitution));
            }
        };
    }

    /** A step whose recover throws (synchronously) the given throwable. */
    private static RecordTransform throwingRecover(Throwable throwable) {
        return new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                throw new RuntimeException(throwable);
            }
        };
    }

    private static StepEdit edit(RecordEdit edit) {
        return new StepEdit(edit);
    }

    private static RecordEdit setValue(String value) {
        return RecordEdit.value(ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static RecordEdit addHeader(String key, String value) {
        return RecordEdit.builder().headers(h -> h.addLast(key, value.getBytes(StandardCharsets.UTF_8))).build();
    }

    private static long recordCount(MemoryRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false).count();
    }

    private static String resolvedValue(MemoryRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false)
                .findFirst()
                .map(record -> {
                    ByteBuffer value = record.value();
                    if (value == null) {
                        return null;
                    }
                    byte[] out = new byte[value.remaining()];
                    value.get(out);
                    return new String(out, StandardCharsets.UTF_8);
                })
                .orElse(null);
    }

    private static List<Header> resolvedHeaders(MemoryRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false)
                .findFirst()
                .map(record -> List.of(record.headers()))
                .orElse(List.of());
    }

    // --- composition ---

    @Test
    void stepsRunInConfiguredOrderAndEditsComposeLastWriterWins() {
        List<String> order = new java.util.ArrayList<>();
        var first = step("first", input -> {
            order.add("first");
            return CompletableFuture.completedFuture(edit(setValue("one")));
        });
        var second = step("second", input -> {
            order.add("second");
            return CompletableFuture.completedFuture(edit(setValue("two")));
        });

        MemoryRecords out = run(List.of(first, second), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(order).containsExactly("first", "second");
        assertThat(resolvedValue(out)).isEqualTo("two");
    }

    @Test
    void headerEditsConcatenateInCallOrder() {
        var first = step("first", input -> outcome(edit(addHeader("x-one", "1"))));
        var second = step("second", input -> outcome(edit(addHeader("x-two", "2"))));

        MemoryRecords out = run(List.of(first, second), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedHeaders(out)).extracting(Header::key).containsExactly("x-one", "x-two");
    }

    @Test
    void laterReplaceAllSupersedesEarlierHeaderState() {
        var first = step("first", input -> outcome(edit(addHeader("x-one", "1"))));
        var second = step("second", input -> outcome(edit(RecordEdit.builder()
                .setHeaders(List.of(new HeaderView("x-two",
                        ByteBuffer.wrap("2".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer())))
                .build())));

        MemoryRecords out = run(List.of(first, second), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedHeaders(out)).extracting(Header::key).containsExactly("x-two");
    }

    // --- failure propagation and attribution ---

    @Test
    void transformIsNotInvokedWhileAFailureIsStandingAndTheEarliestFailureIsAttributed() {
        List<String> invoked = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            invoked.add("failer:transform");
            throw new PermanentTransformException("boom");
        });
        var observer = step("observer", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                invoked.add("observer:transform");
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                invoked.add("observer:recover:" + failure.pluginName() + ":" + failure.stepIndex());
                return CompletableFuture.failedStage(failure.cause());
            }
        });

        assertThatThrownBy(() -> run(List.of(failer, observer), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.stepIndex()).isZero();
                    assertThat(failure.pluginName()).isEqualTo("failer");
                });
        assertThat(invoked).containsExactly("failer:transform", "observer:recover:failer:0");
    }

    @Test
    void defaultRecoverLeavesTheStandingFailureWithOriginAttributionIntact() {
        // a named plugin that does not override recover cannot see the failure at all: the default
        // re-throws the cause and the failure stands, attributed to the original failing step
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var silent = step("silent", input -> keep());

        assertThatThrownBy(() -> run(List.of(failer, silent), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.stepIndex()).isZero();
                    assertThat(failure.pluginName()).isEqualTo("failer");
                });
    }

    @Test
    void downstreamStepsRunOnTheSubstitutionAfterAnAbsorbingRecover() {
        List<String> invoked = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", absorber(RecordEdit.builder().clearValue().build()));
        var downstream = step("downstream", input -> {
            invoked.add("downstream:" + (input.resolved().value() == null ? "cleared" : "present"));
            return keep();
        });

        MemoryRecords out = run(List.of(failer, absorber, downstream), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedValue(out)).isNull();
        assertThat(invoked).containsExactly("downstream:cleared");
    }

    @Test
    void theDegradePathSeesThePartiallyBuiltRecordThroughResolved() {
        AtomicReference<String> seen = new AtomicReference<>();
        var editor = step("editor", input -> outcome(edit(setValue("masked"))));
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var observer = step("observer", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                ByteBuffer value = input.resolved().value();
                byte[] bytes = new byte[value.remaining()];
                value.get(bytes);
                seen.set(new String(bytes, StandardCharsets.UTF_8));
                return outcome(edit(RecordEdit.keep()));
            }
        });

        MemoryRecords out = run(List.of(editor, failer, observer), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(seen.get()).isEqualTo("masked");
        assertThat(resolvedValue(out)).isEqualTo("masked");
    }

    @Test
    void absorbersSubstitutionLandsOnTopOfPreFailureAccumulatedEdits() {
        var editor = step("editor", input -> outcome(edit(setValue("masked"))));
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", absorber(RecordEdit.builder()
                .headers(h -> h.addLast("x-degraded", "yes".getBytes(StandardCharsets.UTF_8)))
                .build()));

        MemoryRecords out = run(List.of(editor, failer, absorber), OUT_OF_CLUSTER, oneRecordBatch());

        // the degrade path saw the partially-built record: the absorber's edit composed on the pre-failure edit
        assertThat(resolvedValue(out)).isEqualTo("masked");
        assertThat(resolvedHeaders(out)).extracting(Header::key).containsExactly("x-degraded");
    }

    @Test
    void anExceptionOutOfRecoverKeepsTheStandingFailureAndLaterStepsStillGetRecover() {
        List<String> invoked = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var broken = step("broken", throwingRecover(new IllegalStateException("recover blew up")));
        var later = step("later", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                invoked.add("later:transform");
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                invoked.add("later:recover:" + failure.pluginName());
                return CompletableFuture.failedStage(failure.cause());
            }
        });

        assertThatThrownBy(() -> run(List.of(failer, broken, later), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.stepIndex()).isZero();
                    assertThat(failure.pluginName()).isEqualTo("failer");
                });
        assertThat(invoked).containsExactly("later:recover:failer");
    }

    @Test
    void aRecoverCompletingExceptionallyKeepsTheStandingFailure() {
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var exceptional = step("exceptional", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                return CompletableFuture.failedFuture(new RuntimeException("async recover blew up"));
            }
        });

        assertThatThrownBy(() -> run(List.of(failer, exceptional), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("failer"));
    }

    @Test
    void aRecoverCompletingWithAnUnexpectedFailureExceptionKeepsTheStandingFailure() {
        // a recover that throws a TransformException of its own is still not re-attributed: the standing
        // failure keeps its origin
        var failer = step("failer", input -> {
            throw new TemporaryTransformException("boom");
        });
        var thrower = step("thrower", throwingRecover(new PermanentTransformException("recover's own failure")));

        assertThatThrownBy(() -> run(List.of(failer, thrower), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.pluginName()).isEqualTo("failer");
                    assertThat(failure.cause()).isInstanceOf(TemporaryTransformException.class);
                });
    }

    @Test
    void aRecoverCompletingWithNullKeepsTheStandingFailure() {
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var broken = step("broken", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return keep();
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                return CompletableFuture.<StepOutcome> completedFuture(null);
            }
        });

        assertThatThrownBy(() -> run(List.of(failer, broken), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("failer"));
    }

    @Test
    void stepReturningEditAfterFailureAbsorbsIt() {
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", absorber(RecordEdit.builder().clearValue().build()));

        MemoryRecords out = run(List.of(failer, absorber), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedValue(out)).isNull();
    }

    @Test
    void aStepAbsorbingAFailureIsReportedWithTheStepsAttribution() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", absorber(RecordEdit.builder().clearValue().build()));

        MemoryRecords out = run(List.of(failer, absorber), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        assertThat(resolvedValue(out)).isNull();
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().absorption())
                .isEqualTo(new RecordFold.Absorption.ByStep(1, "absorber"));
        assertThat(absorbed.getFirst().absorption().absorber()).isEqualTo("absorber");
        assertThat(absorbed.getFirst().failure().pluginName()).isEqualTo("failer");
        assertThat(absorbed.getFirst().failure().stepIndex()).isZero();
    }

    @Test
    void temporaryFailureKindTravelsWithTheAttribution() {
        var dep = step("dep", input -> {
            throw new TemporaryTransformException("registry down");
        });

        assertThatThrownBy(() -> run(List.of(dep), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().cause())
                        .isInstanceOf(TemporaryTransformException.class));
    }

    @Test
    void pluginReturningNullStageFailsTheRecordWithAttribution() {
        var broken = step("broken", input -> null);

        assertThatThrownBy(() -> run(List.of(broken), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("broken"));
    }

    @Test
    void pluginCompletingWithNullOutcomeFailsTheRecordWithAttribution() {
        var broken = step("broken", input -> CompletableFuture.completedFuture(null));

        assertThatThrownBy(() -> run(List.of(broken), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("broken"));
    }

    @Test
    void pluginThrowingErrorFailsTheRecordWithAttribution() {
        var broken = step("broken", input -> {
            throw new OutOfMemoryError("simulated");
        });

        assertThatThrownBy(() -> run(List.of(broken), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("broken"));
    }

    @Test
    void asynchronouslyFailingPluginIsAttributedToItsStep() {
        var plugin = step("broken", input -> CompletableFuture.failedFuture(new PermanentTransformException("async boom")));

        assertThatThrownBy(() -> run(List.of(plugin), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.pluginName()).isEqualTo("broken");
                    assertThat(failure.stepIndex()).isZero();
                });
    }

    // --- the drop rule ---

    @Test
    void dropIsAppliedOnFetchButRejectedAtTheFoldBoundaryOnProduce() {
        var dropper = step("dropper", input -> outcome(edit(RecordEdit.drop())));

        MemoryRecords dropped = run(List.of(dropper), OUT_OF_CLUSTER, oneRecordBatch());
        assertThat(recordCount(dropped))
                .as("dropped records leave no data records behind")
                .isZero();

        assertThatThrownBy(() -> run(List.of(dropper), INTO_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.pluginName()).isEqualTo("dropper");
                });
    }

    @Test
    void recordingPluginJournalsTheResolvedRecord() {
        String id = "record-plugin-fold-test";
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
        var recording = step("recording", new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin()
                .configure(new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.Config(id), null));

        run(List.of(recording), OUT_OF_CLUSTER, oneRecordBatch());

        var invocations = io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.state(id).invocations();
        assertThat(invocations).hasSize(1);
        assertThat(invocations.getFirst().batchOrdinal()).isZero();
        assertThat(invocations.getFirst().resolvedValueSize()).isEqualTo(1);
        assertThat(invocations.getFirst().resolvedHeaderCount()).isZero();
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
    }

    @Test
    void aDropEditShortCircuitsTheRestOfThePipeline() {
        List<String> invoked = new java.util.ArrayList<>();
        var dropper = step("dropper", input -> outcome(edit(RecordEdit.drop())));
        var after = step("after", input -> {
            invoked.add("after:transform");
            return keep();
        });

        MemoryRecords dropped = run(List.of(dropper, after), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(recordCount(dropped)).isZero();
        assertThat(invoked).isEmpty();
    }

    @Test
    void aDropEditInAnIntoClusterPipelineFailsTheRecordAndShortCircuitsIt() {
        List<String> invoked = new java.util.ArrayList<>();
        var dropper = step("dropper", input -> outcome(edit(RecordEdit.drop())));
        var after = step("after", input -> {
            invoked.add("after:transform");
            return keep();
        });

        assertThatThrownBy(() -> run(List.of(dropper, after), INTO_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().pluginName()).isEqualTo("dropper"));
        assertThat(invoked).isEmpty();
    }

    @Test
    void scriptedFailurePluginAsyncPathIsAttributedWithItsKind() {
        var scripted = step("scripted", new io.github.tombentley.kroxylicious.manipulation.testplugins.ScriptedFailurePlugin()
                .configure(new io.github.tombentley.kroxylicious.manipulation.testplugins.ScriptedFailurePlugin.Config("boom", "temporary", true), null));

        assertThatThrownBy(() -> run(List.of(scripted), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.pluginName()).isEqualTo("scripted");
                    assertThat(failure.cause()).isInstanceOf(TemporaryTransformException.class);
                });
    }

    // --- manipulation-as-block: one block per manipulation, failure scoped to its block ---

    @Test
    void aFailureInOneBlockSkipsOnlyThatBlockAndTheNextBlockAppliesToTheRawRecord() {
        // the #25 fix: A (passthrough) fails; B's edits land on the raw record
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));
        var marker = step("marker", input -> outcome(edit(setValue("b-applied"))));

        MemoryRecords out = runBlocks(blocksOf(List.of(failer), List.of(marker)), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        assertThat(resolvedValue(out)).isEqualTo("b-applied");
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().absorption())
                .isEqualTo(new RecordFold.Absorption.ByPolicy(new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH)));
        assertThat(absorbed.getFirst().failure().pluginName()).isEqualTo("failer");
        assertThat(absorbed.getFirst().failure().stepIndex()).isZero();
    }

    @Test
    void passthroughDiscardsOnlyTheFailedBlocksEditsAndTheNextBlockSeesTheRecordAsOfTheBlocksStart() {
        AtomicReference<String> seen = new AtomicReference<>();
        var editor = step("editor", input -> outcome(edit(setValue("edited"))));
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));
        var observer = step("observer", input -> {
            ByteBuffer value = input.resolved().value();
            byte[] bytes = new byte[value.remaining()];
            value.get(bytes);
            seen.set(new String(bytes, StandardCharsets.UTF_8));
            return keep();
        });

        MemoryRecords out = runBlocks(blocksOf(List.of(editor, failer), List.of(observer)), OUT_OF_CLUSTER, oneRecordBatch());

        // the failing manipulation contributes nothing, not even its pre-failure edit; the next block sees the raw record
        assertThat(seen.get()).isEqualTo("v");
        assertThat(resolvedValue(out)).isEqualTo("v");
    }

    @Test
    void editsOfBlocksBeforeTheFailedOneSurviveItsPassthrough() {
        AtomicReference<String> seen = new AtomicReference<>();
        var good = step("good", input -> outcome(edit(setValue("masked"))));
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));
        var observer = step("observer", input -> {
            ByteBuffer value = input.resolved().value();
            byte[] bytes = new byte[value.remaining()];
            value.get(bytes);
            seen.set(new String(bytes, StandardCharsets.UTF_8));
            return keep();
        });

        MemoryRecords out = runBlocks(blocksOf(List.of(good), List.of(failer), List.of(observer)), OUT_OF_CLUSTER, oneRecordBatch());

        // the successful block's edit is the checkpoint the failed block falls back to; B sees it
        assertThat(seen.get()).isEqualTo("masked");
        assertThat(resolvedValue(out)).isEqualTo("masked");
    }

    @Test
    void anAbsorbingBlockContinuesToItsRemainingStepsAndTheNextBlockRuns() {
        AtomicReference<String> seen = new AtomicReference<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", absorber(RecordEdit.builder().clearValue().build()));
        var marker = step("marker", input -> {
            seen.set(input.resolved().value() == null ? "cleared" : "present");
            return keep();
        });
        var downstream = step("downstream", input -> outcome(edit(setValue("b-applied"))));

        MemoryRecords out = runBlocks(blocksOf(List.of(failer, absorber, marker), List.of(downstream)), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(seen.get()).isEqualTo("cleared");
        assertThat(resolvedValue(out)).isEqualTo("b-applied");
    }

    @Test
    void aFailInOneBlockSkipsEveryLaterBlockAndFailsTheRecord() {
        AtomicReference<Boolean> invoked = new AtomicReference<>(false);
        var ok = step("ok", input -> keep());
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, FAIL);
        var observer = step("observer", input -> {
            invoked.set(true);
            return keep();
        });

        assertThatThrownBy(() -> runBlocks(blocksOf(List.of(ok), List.of(failer), List.of(observer)), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().stepIndex()).isEqualTo(1));
        assertThat(invoked.get()).isFalse();
    }

    @Test
    void aRespondInOneBlockSkipsEveryLaterBlockAndFailsTheRecord() {
        AtomicReference<Boolean> invoked = new AtomicReference<>(false);
        var ok = step("ok", input -> keep());
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.RESPOND));
        var observer = step("observer", input -> {
            invoked.set(true);
            return keep();
        });

        assertThatThrownBy(() -> runBlocks(blocksOf(List.of(ok), List.of(failer), List.of(observer)), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().stepIndex()).isEqualTo(1));
        assertThat(invoked.get()).isFalse();
    }

    @Test
    void aDropInOneBlockExcisesTheRecordAndLaterBlocksAreNotInvoked() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        AtomicReference<Boolean> invoked = new AtomicReference<>(false);
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.DROP));
        var observer = step("observer", input -> {
            invoked.set(true);
            return keep();
        });

        MemoryRecords out = runBlocks(blocksOf(List.of(failer), List.of(observer)), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        assertThat(recordCount(out)).isZero();
        assertThat(invoked.get()).isFalse();
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().absorption())
                .isEqualTo(new RecordFold.Absorption.ByPolicy(new ErrorPolicy(ErrorPolicy.Policy.DROP)));
    }

    @Test
    void aManufacturedIntoClusterDropFallsToTheBlocksCatchAndTheNextBlockRunsOnTheCheckpointedRecord() {
        // a drop edit in an INTO_CLUSTER pipeline manufactures an attributed failure; the block's passthrough catch
        // resolves it as "this manipulation contributes nothing" and the pipeline proceeds
        var dropper = step("dropper", input -> outcome(edit(RecordEdit.drop())), new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));
        var marker = step("marker", input -> outcome(edit(setValue("b-applied"))));

        MemoryRecords out = runBlocks(blocksOf(List.of(dropper), List.of(marker)), INTO_CLUSTER, oneRecordBatch());

        assertThat(resolvedValue(out)).isEqualTo("b-applied");
    }

    @Test
    void emptyStepBlocksAreTransparentAndDoNotShiftPipelineIndices() {
        var ok = step("ok", input -> keep());
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });

        assertThatThrownBy(() -> runBlocks(blocksOf(List.of(ok), List.of(), List.of(failer)), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().stepIndex()).isEqualTo(1));
    }

    @Test
    void aFailingBlockCheckpointsAtItsStartNotAtTheLastSuccessfulBlock() {
        // two passthrough blocks in a row: each contributes nothing, not even its absorbed predecessors' edits
        var editorA = step("editorA", input -> outcome(edit(setValue("A"))));
        var failerA = step("failerA", input -> {
            throw new PermanentTransformException("boomA");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));
        var editorB = step("editorB", input -> outcome(edit(setValue("B"))));
        var failerB = step("failerB", input -> {
            throw new PermanentTransformException("boomB");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));

        MemoryRecords out = runBlocks(blocksOf(List.of(editorA, failerA), List.of(editorB, failerB)), OUT_OF_CLUSTER, oneRecordBatch());

        // both manipulations fail, so neither contributes; the record goes out as written
        assertThat(resolvedValue(out)).isEqualTo("v");
    }

    @Test
    void aDropEditEndsEveryBlockAndThePipeline() {
        List<String> invoked = new java.util.ArrayList<>();
        var dropper = step("dropper", input -> outcome(edit(RecordEdit.drop())));
        var afterInBlock = step("afterInBlock", input -> {
            invoked.add("afterInBlock");
            return keep();
        });
        var laterBlock = step("laterBlock", input -> {
            invoked.add("laterBlock");
            return keep();
        });

        MemoryRecords out = runBlocks(blocksOf(List.of(dropper, afterInBlock), List.of(laterBlock)), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(recordCount(out)).isZero();
        assertThat(invoked).isEmpty();
    }

    // --- concurrency ---

    @Test
    void aHeldStepHoldsUpTheRecordAndTheWindowSlot() {
        var latency = step("latency", new io.github.tombentley.kroxylicious.manipulation.testplugins.LatencyPlugin()
                .configure(new io.github.tombentley.kroxylicious.manipulation.testplugins.LatencyPlugin.Config("fold-hold-test"), null));
        List<String> executed = new java.util.ArrayList<>();
        var after = step("after", input -> {
            executed.add("after");
            return keep();
        });

        TransformOptions options = TransformOptions.builder()
                .executor(INLINE)
                .windowSize(50)
                .build();
        ByteBufferOutputStream out = newBuffer();
        CompletionStage<MemoryRecords> stage = RecordFrames.of(oneRecordBatch())
                .applyAsync(BatchTransform.keep(),
                        RecordFold.create(List.of(new RecordFold.Block(List.of(latency, after))), OUT_OF_CLUSTER, INLINE, recordsMeter(), FAIL, (failure, policy) -> {
                        }, TOPIC, PARTITION, SUBJECT), out, options);

        // the latency step holds its stage open; the record must not advance to the next step
        assertThat(stage.toCompletableFuture().isDone()).isFalse();
        assertThat(executed).isEmpty();
        assertThat(io.github.tombentley.kroxylicious.manipulation.testplugins.LatencyPlugin.release("fold-hold-test")).isTrue();
        stage.toCompletableFuture().join();
        assertThat(executed).containsExactly("after");
    }

    @Test
    void oneWindowSlotIsOccupiedPerRecordAndStepsNeverOverlapForTheSameRecord() {
        Map<Long, AtomicInteger> inFlight = new ConcurrentHashMap<>();
        AtomicInteger maxInFlight = new AtomicInteger();
        List<ConfiguredStep> six = new java.util.ArrayList<>();
        for (int i = 0; i < 6; i++) {
            int stepIndex = i;
            six.add(step("step-" + i, input -> {
                int current = inFlight.computeIfAbsent(input.offset(), k -> new AtomicInteger()).incrementAndGet();
                maxInFlight.accumulateAndGet(current, Math::max);
                try {
                    return keep();
                }
                finally {
                    inFlight.get(input.offset()).decrementAndGet();
                }
            }));
        }

        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8)),
                new SimpleRecord(101L, "k2".getBytes(StandardCharsets.UTF_8), "v2".getBytes(StandardCharsets.UTF_8)),
                new SimpleRecord(102L, "k3".getBytes(StandardCharsets.UTF_8), "v3".getBytes(StandardCharsets.UTF_8)));
        run(six, OUT_OF_CLUSTER, input);

        assertThat(maxInFlight.get()).isEqualTo(1);
    }

    // --- attribution across the flattened pipeline ---

    @Test
    void pipelineIndexCountsStepsAcrossMatchingManipulations() {
        var ok = step("ok", input -> keep());
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });

        assertThatThrownBy(() -> run(List.of(ok, ok, ok, failer), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).failure().stepIndex()).isEqualTo(3));
    }

    @Test
    void emptyPipelineIsKeepWithoutInvokingAnyStep() {
        MemoryRecords out = run(List.of(), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedValue(out)).isEqualTo("v");
    }

    // --- block onError policy application (the block's catch, at the block's end) ---

    @Test
    void survivingFailureWithPassthroughPolicyEmitsTheRecordUntouchedAndReportsIt() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));

        MemoryRecords out = run(List.of(failer), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        assertThat(resolvedValue(out)).isEqualTo("v");
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().absorption())
                .isEqualTo(new RecordFold.Absorption.ByPolicy(new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH)));
        assertThat(absorbed.getFirst().absorption().absorber()).isEqualTo("passthrough");
        assertThat(absorbed.getFirst().failure().pluginName()).isEqualTo("failer");
    }

    @Test
    void passthroughDiscardsEditsAccumulatedBeforeTheFailure() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var editor = step("editor", input -> outcome(edit(setValue("changed"))));
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));

        MemoryRecords out = run(List.of(editor, failer), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        // the raw record goes out, not the partially-edited one
        assertThat(resolvedValue(out)).isEqualTo("v");
        assertThat(absorbed).hasSize(1);
    }

    @Test
    void survivingFailureWithDropPolicyExcisesTheRecordAndReportsIt() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.DROP));

        MemoryRecords out = run(List.of(failer), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption)));

        assertThat(recordCount(out)).isZero();
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().absorption())
                .isEqualTo(new RecordFold.Absorption.ByPolicy(new ErrorPolicy(ErrorPolicy.Policy.DROP)));
        assertThat(absorbed.getFirst().absorption().absorber()).isEqualTo("drop");
        assertThat(absorbed.getFirst().failure().pluginName()).isEqualTo("failer");
    }

    @Test
    void dropPolicyOnProduceFailsClosedRatherThanDroppingTheRecord() {
        // a drop policy is rejected at startup for produce; the fold refuses to honour one either
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.DROP));

        assertThatThrownBy(() -> run(List.of(failer), INTO_CLUSTER, oneRecordBatch(), FAIL,
                (failure, absorption) -> absorbed.add(new Absorbed(failure, absorption))))
                .isInstanceOf(FoldFailureException.class);
        assertThat(absorbed).isEmpty();
    }

    @Test
    void respondPolicyPropagatesExceptionally() {
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.RESPOND));

        assertThatThrownBy(() -> run(List.of(failer), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class);
    }

    @Test
    void recordPositionInBatchTravelsOnTheException() {
        // the failing record is the *second* record of the *second* batch: well behind both the batch ordinal
        // and its index across the whole partition's records
        MemoryRecords input = concat(twoRecordsAt(0L, "keep0", "keep1"), twoRecordsAt(2L, "keep2", "fail-me"));
        var failer = step("failer", in -> {
            ByteBuffer value = in.resolved().value();
            byte[] bytes = new byte[value.remaining()];
            value.get(bytes);
            if ("fail-me".equals(new String(bytes, StandardCharsets.UTF_8))) {
                throw new PermanentTransformException("boom");
            }
            return keep();
        });

        assertThatThrownBy(() -> run(List.of(failer), OUT_OF_CLUSTER, input))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> assertThat(((FoldFailureException) e).recordIndexInBatch()).isEqualTo(1));
    }

    private static MemoryRecords twoRecordsAt(long baseOffset, String value0, String value1) {
        return MemoryRecords.withRecords(baseOffset, Compression.NONE,
                new SimpleRecord(100L, ("k" + baseOffset).getBytes(StandardCharsets.UTF_8), value0.getBytes(StandardCharsets.UTF_8)),
                new SimpleRecord(100L, ("k" + (baseOffset + 1)).getBytes(StandardCharsets.UTF_8), value1.getBytes(StandardCharsets.UTF_8)));
    }

    private static MemoryRecords concat(MemoryRecords first, MemoryRecords second) {
        ByteBuffer a = first.buffer().duplicate();
        ByteBuffer b = second.buffer().duplicate();
        ByteBuffer out = ByteBuffer.allocate(a.remaining() + b.remaining());
        out.put(a);
        out.put(b);
        out.flip();
        return MemoryRecords.readableRecords(out);
    }
}
