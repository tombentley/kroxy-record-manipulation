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

import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.records.BatchTransform;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordFrames;
import io.github.tombentley.kroxylicious.manipulation.records.TransformOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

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

    private record Absorbed(StepFailure failure, ErrorPolicy policy) {}

    private MemoryRecords run(List<ConfiguredStep> steps, Direction direction, MemoryRecords input) {
        return run(steps, direction, input, FAIL, (failure, policy) -> {
        });
    }

    private MemoryRecords run(List<ConfiguredStep> steps, Direction direction, MemoryRecords input,
                              ErrorPolicy defaultPolicy, RecordFold.FailureReporter reporter) {
        TransformOptions options = TransformOptions.builder()
                .executor(INLINE)
                .windowSize(50)
                .build();
        ByteBufferOutputStream out = newBuffer();
        CompletionStage<MemoryRecords> stage = RecordFrames.of(input)
                .applyAsync(BatchTransform.keep(), RecordFold.create(steps, direction, INLINE, recordsMeter(), defaultPolicy, reporter, TOPIC, PARTITION, SUBJECT), out,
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

    private static ConfiguredStep step(String plugin, io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform transform) {
        return new ConfiguredStep(plugin, transform, FAIL);
    }

    private static ConfiguredStep step(String plugin, io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform transform, ErrorPolicy policy) {
        return new ConfiguredStep(plugin, transform, policy);
    }

    private static CompletionStage<StepOutcome> keep() {
        return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
    }

    private static CompletionStage<StepOutcome> outcome(StepOutcome outcome) {
        return CompletableFuture.completedFuture(outcome);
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
    void everyStepExecutesAndTheEarliestFailureIsAttributed() {
        List<String> executed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var observer = step("observer", input -> {
            executed.add("observer:" + (input.pending() instanceof StepFailure ? "failure" : "edit"));
            // pass the failure through, unchanged
            return CompletableFuture.completedFuture(input.pending());
        });
        var fabricator = step("fabricator", input -> {
            executed.add("fabricator");
            return outcome(new StepFailure(new PermanentTransformException("fabricated"), 2, "fabricator"));
        });

        assertThatThrownBy(() -> run(List.of(failer, observer, fabricator), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.stepIndex()).isZero();
                    assertThat(failure.pluginName()).isEqualTo("failer");
                });
        assertThat(executed).containsExactly("observer:failure", "fabricator");
    }

    @Test
    void stepReturningEditAfterFailureAbsorbsIt() {
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        });
        var absorber = step("absorber", input -> outcome(edit(RecordEdit.builder().clearValue().build())));

        MemoryRecords out = run(List.of(failer, absorber), OUT_OF_CLUSTER, oneRecordBatch());

        assertThat(resolvedValue(out)).isNull();
    }

    @Test
    void stepFabricatingAFailureIsAttributedToItsOwnPosition() {
        // a step cannot know its pipeline position; a self-reported StepFailure with a guessed index or
        // name is re-attributed to the step's real position and plugin before the terminal policy sees it
        var fabricator = step("fabricator", input -> outcome(new StepFailure(new PermanentTransformException("fabricated"), 999, "not-me")));

        assertThatThrownBy(() -> run(List.of(fabricator), OUT_OF_CLUSTER, oneRecordBatch()))
                .isInstanceOf(FoldFailureException.class)
                .satisfies(e -> {
                    StepFailure failure = ((FoldFailureException) e).failure();
                    assertThat(failure.stepIndex()).isZero();
                    assertThat(failure.pluginName()).isEqualTo("fabricator");
                });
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
    void recordingPluginSeesKeepPendingAndResolvedMembers() {
        String id = "record-plugin-fold-test";
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
        var recording = step("recording", new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin()
                .configure(new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.Config(id), null));

        run(List.of(recording), OUT_OF_CLUSTER, oneRecordBatch());

        var invocations = io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.state(id).invocations();
        assertThat(invocations).hasSize(1);
        assertThat(invocations.getFirst().pending()).isEqualTo("keep");
        assertThat(invocations.getFirst().batchOrdinal()).isZero();
        assertThat(invocations.getFirst().resolvedValueSize()).isEqualTo(1);
        assertThat(invocations.getFirst().resolvedHeaderCount()).isZero();
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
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
                .applyAsync(BatchTransform.keep(), RecordFold.create(List.of(latency, after), OUT_OF_CLUSTER, INLINE, recordsMeter(), FAIL, (failure, policy) -> {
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
                int current = inFlight.computeIfAbsent(input.original().offset(), k -> new AtomicInteger()).incrementAndGet();
                maxInFlight.accumulateAndGet(current, Math::max);
                try {
                    return keep();
                }
                finally {
                    inFlight.get(input.original().offset()).decrementAndGet();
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

    // --- terminal error policy application ---

    @Test
    void survivingFailureWithPassthroughPolicyEmitsTheRecordUntouchedAndReportsIt() {
        List<Absorbed> absorbed = new java.util.ArrayList<>();
        var failer = step("failer", input -> {
            throw new PermanentTransformException("boom");
        }, new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH));

        MemoryRecords out = run(List.of(failer), OUT_OF_CLUSTER, oneRecordBatch(), FAIL,
                (failure, policy) -> absorbed.add(new Absorbed(failure, policy)));

        assertThat(resolvedValue(out)).isEqualTo("v");
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().policy().policy()).isEqualTo(ErrorPolicy.Policy.PASSTHROUGH);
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
                (failure, policy) -> absorbed.add(new Absorbed(failure, policy)));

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
                (failure, policy) -> absorbed.add(new Absorbed(failure, policy)));

        assertThat(recordCount(out)).isZero();
        assertThat(absorbed).hasSize(1);
        assertThat(absorbed.getFirst().policy().policy()).isEqualTo(ErrorPolicy.Policy.DROP);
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
                (failure, policy) -> absorbed.add(new Absorbed(failure, policy))))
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
            ByteBuffer value = in.original().value();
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
