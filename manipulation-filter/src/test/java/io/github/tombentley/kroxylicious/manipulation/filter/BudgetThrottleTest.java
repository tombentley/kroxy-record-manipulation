/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.testing.filter.assertj.MockFilterContextAssert;
import io.kroxylicious.testing.filter.context.MockFilterContext;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.budget.InflightBudget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ResourceControl;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.testplugins.LatencyPlugin;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Fault-injection tests for the inflight budget: a produce request that matches a manipulation may not begin
 * record processing until its reservation fits in the (deliberately tiny) budget, and the reservation is released
 * on the success path and on the failure path alike.
 *
 * <p>The "budget exhausted" state is observed as <em>the returned future does not complete</em> — precisely the
 * property the proxy's deferred-stage machinery observes to pause reading from the client, so a blocked produce
 * manifests as a paused socket, never as a failed or dropped record. The proxy's own 20s defer timeout is a
 * runtime behaviour of the kroxylicious filter handler, not of this filter, and is exercised only by the
 * integration tests (P13).</p>
 */
class BudgetThrottleTest {

    private static final Executor INLINE = Runnable::run;
    private static final String TOPIC = "orders";
    private static final Header[] NO_HEADERS = new Header[0];
    private static final ErrorPolicy FAIL = new ErrorPolicy(ErrorPolicy.Policy.FAIL);
    private static final RecordTransform KEEP = input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));

    @Test
    void secondMessageWaitsForBudgetUntilTheFirstCompletes() {
        // the budget fits exactly one message: the second must not be processed until the first releases its bytes
        long charge = chargeOfOneMessage();
        var latency = latencyTransform("throttle-gate");
        var init = init(charge, FAIL, latency);
        var filter = new RecordManipulationFilter(init, INLINE);

        var request1 = produceRequest(TOPIC, "payload");
        var request2 = produceRequest(TOPIC, "payload");
        var header1 = new RequestHeaderData();
        var header2 = new RequestHeaderData();
        var context1 = MockFilterContext.builder(header1, request1).build();
        var context2 = MockFilterContext.builder(header2, request2).build();

        var stage1 = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header1, request1, context1);
        var stage2 = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header2, request2, context2);

        // message 1 runs until the latency gate holds it; message 2 cannot even start — its future stays pending
        assertThat(stage1.toCompletableFuture().isDone()).isFalse();
        assertThat(stage2.toCompletableFuture().isDone()).isFalse();
        assertThat(LatencyPlugin.isArmed("throttle-gate")).isTrue();
        assertThat(init.budget().available()).isZero();
        assertThat(init.budget().waiterCount()).isEqualTo(1);

        // releasing message 1's record lets it finish, forward and release the budget; the budget then grants message 2
        assertThat(LatencyPlugin.release("throttle-gate")).isTrue();

        assertThat(stage1.toCompletableFuture().isDone()).isTrue();
        MockFilterContextAssert.assertThat(stage1.toCompletableFuture().join()).isForwardRequest();

        // message 2 now holds the budget and runs until its own gate arm
        assertThat(stage2.toCompletableFuture().isDone()).isFalse();
        assertThat(LatencyPlugin.isArmed("throttle-gate")).isTrue();
        assertThat(init.budget().waiterCount()).isZero();

        assertThat(LatencyPlugin.release("throttle-gate")).isTrue();

        assertThat(stage2.toCompletableFuture().isDone()).isTrue();
        MockFilterContextAssert.assertThat(stage2.toCompletableFuture().join()).isForwardRequest();
        assertThat(init.budget().available()).isEqualTo(charge);
        assertThat(init.budget().waiterCount()).isZero();
    }

    @Test
    void budgetIsReleasedOnTheFailurePath() {
        long charge = chargeOfOneMessage();
        var failing = explodingTransform();
        var init = init(charge, FAIL, failing);
        var filter = new RecordManipulationFilter(init, INLINE);

        var request1 = produceRequest(TOPIC, "payload");
        var header1 = new RequestHeaderData();
        var context1 = MockFilterContext.builder(header1, request1).build();
        var stage1 = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header1, request1, context1);

        Throwable thrown = catchThrowable(() -> stage1.toCompletableFuture().join());
        // the step threw a permanent TransformException; the pipeline wraps it with (step index + plugin name) attribution
        assertThat(thrown).isInstanceOfSatisfying(CompletionException.class,
                completion -> assertThat(completion.getCause()).isInstanceOfSatisfying(FoldFailureException.class,
                        fold -> assertThat(fold.failure().cause()).isInstanceOf(TransformException.class)));

        // the budget is fully released even though the message failed
        assertThat(init.budget().available()).isEqualTo(charge);

        // and a subsequent message can be processed
        var latencyInit = init(charge, FAIL, latencyTransform("failure-gate"));
        var latencyFilter = new RecordManipulationFilter(latencyInit, INLINE);
        var request2 = produceRequest(TOPIC, "payload");
        var header2 = new RequestHeaderData();
        var context2 = MockFilterContext.builder(header2, request2).build();
        var stage2 = latencyFilter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header2, request2, context2);
        assertThat(stage2.toCompletableFuture().isDone()).isFalse();
        assertThat(LatencyPlugin.release("failure-gate")).isTrue();
        assertThat(stage2.toCompletableFuture().isDone()).isTrue();
        MockFilterContextAssert.assertThat(stage2.toCompletableFuture().join()).isForwardRequest();
    }

    @Test
    void unmatchedMessageIsNotCharged() {
        var init = init(1, FAIL, latencyTransform("unmatched-gate"));
        var filter = new RecordManipulationFilter(init, INLINE);

        var request = produceRequest("some-other-topic", "payload");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();
        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        MockFilterContextAssert.assertThat(stage.toCompletableFuture().join()).isForwardRequest();
        assertThat(init.budget().available()).isEqualTo(1);
        assertThat(init.budget().waiterCount()).isZero();
    }

    @Test
    void allocationSmokeAcross100SequentialManipulationsLeavesBudgetIntact() {
        var init = init(chargeOfOneMessage(), FAIL, KEEP);
        var filter = new RecordManipulationFilter(init, INLINE);

        for (int i = 0; i < 100; i++) {
            var request = produceRequest(TOPIC, "payload");
            var header = new RequestHeaderData();
            var context = MockFilterContext.builder(header, request).build();
            var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);
            MockFilterContextAssert.assertThat(stage.toCompletableFuture().join()).isForwardRequest();
            assertThat(init.budget().available()).isEqualTo(init.budget().capacity());
            assertThat(init.budget().waiterCount()).isZero();
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static long chargeOfOneMessage() {
        // the estimate for one message with the shared defaults (4.0 / 2.0); the probe must carry the same
        // record content as the messages the tests send
        var probe = records("payload");
        var items = List.of(new PartitionWorkItem(TOPIC, 0, Subject.anonymous(), probe, List.of(), r -> {
        }, c -> {
        }));
        long charge = MessageCharge.of(items, ResourceControl.DEFAULT_COMPRESSION_RATIO,
                ResourceControl.DEFAULT_OUTPUT_TO_INPUT_SIZE_RATIO);
        assertThat(charge).isPositive();
        return charge;
    }

    private static Init init(long inflightBudgetBytes, ErrorPolicy policy, RecordTransform transform) {
        var configured = new ConfiguredStep("budget-test-plugin", transform, policy);
        var manipulation = new CompiledManipulation(Direction.INTO_CLUSTER, subject -> true, TOPIC::equals, null, null,
                policy, List.of(configured));
        var resourceControl = new ResourceControl(inflightBudgetBytes, null, null, null, null);
        var budget = new InflightBudget(resourceControl.inflightBudgetBytes());
        return new Init(List.of(manipulation), Map.of(), 50, List.of(), policy, resourceControl, budget);
    }

    private static RecordTransform latencyTransform(String gateId) {
        return new LatencyPlugin().configure(new LatencyPlugin.Config(gateId), null);
    }

    private static RecordTransform explodingTransform() {
        return input -> {
            if (input.pending() instanceof StepFailure failure) {
                return CompletableFuture.completedFuture(failure);
            }
            throw new PermanentTransformException("boom");
        };
    }

    private static MemoryRecords records(String... values) {
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(RecordTestUtils.record(i, RecordTestUtils.DEFAULT_TIMESTAMP, null, values[i].getBytes(UTF_8), NO_HEADERS));
        }
        return RecordTestUtils.memoryRecords(records);
    }

    private static ProduceRequestData produceRequest(String topicName, String... values) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setRecords(records(values)))));
        return request;
    }
}
