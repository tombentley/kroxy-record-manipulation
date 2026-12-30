/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.MutableRecordBatch;
import io.kroxylicious.testing.filter.assertj.MockFilterContextAssert;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.filter.config.CompressionTarget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Manipulation;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Then;
import io.github.tombentley.kroxylicious.manipulation.filter.config.When;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.testplugins.FailingPayload;
import io.github.tombentley.kroxylicious.manipulation.testplugins.UpperCasePayload;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end bridge tests: a step configured as {@code plugin: ApplyTo} nests a payload-scope plugin, and the
 * configured pipeline runs through the record pipeline on the produce path — including composing with the batch axis
 * (recompression + record pipeline in one pass), failing the partition when the nested step fails, and answering
 * {@code UNKNOWN_SERVER_ERROR} with the {@code temporary} metric category when the nested step fails temporarily.
 */
class ApplyToBridgeFilterTest {

    private static final Executor INLINE = Runnable::run;
    private static final String TOPIC = "orders";

    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void addMeterRegistry() {
        meterRegistry = new SimpleMeterRegistry();
        Metrics.globalRegistry.add(meterRegistry);
    }

    @AfterEach
    void removeMeterRegistry() {
        Metrics.globalRegistry.remove(meterRegistry);
    }

    private static RecordManipulationConfig config(Then then) {
        return new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.FAIL), null, null,
                List.of(new Manipulation(new When(Direction.INTO_CLUSTER, null, null), then)));
    }

    private static StepConfig valueUpperCase() {
        return new StepConfig("ApplyTo",
                new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                        new ApplyToConfig.Via("UpperCasePayload", new UpperCasePayload.Config())));
    }

    private static StepConfig valueViaFailing() {
        return new StepConfig("ApplyTo",
                new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                        new ApplyToConfig.Via("FailingPayload", new FailingPayload.Config("payload is not JSON"))));
    }

    private static StepConfig valueViaTemporaryFailing() {
        return new StepConfig("ApplyTo",
                new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                        new ApplyToConfig.Via("TempFailingPayload", java.util.Map.of())));
    }

    /** A payload-scope plugin that fails every member with a temporary failure. */
    private static PayloadTransformService<Object> tempFailingPayload() {
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture
                        .failedFuture(new TemporaryTransformException("registry down"));
            }
        };
    }

    private static RecordManipulationFilter filter(RecordManipulationConfig config) {
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "ApplyTo", new ApplyTo())
                .with(PayloadTransformService.class, "UpperCasePayload", new UpperCasePayload())
                .with(PayloadTransformService.class, "FailingPayload", new FailingPayload());
        var init = new RecordManipulation().initialize(context, config);
        return new RecordManipulationFilter(init, INLINE);
    }

    private static MemoryRecords records(String... values) {
        List<io.kroxylicious.kafka.common.record.internal.Record> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(io.kroxylicious.testing.filter.record.RecordTestUtils.record(i,
                    io.kroxylicious.testing.filter.record.RecordTestUtils.DEFAULT_TIMESTAMP, null,
                    values[i].getBytes(StandardCharsets.UTF_8), new io.kroxylicious.kafka.common.header.Header[0]));
        }
        return io.kroxylicious.testing.filter.record.RecordTestUtils.memoryRecords(records);
    }

    private static io.kroxylicious.kafka.common.message.ProduceRequestData produceRequest(MemoryRecords records) {
        var request = new io.kroxylicious.kafka.common.message.ProduceRequestData();
        request.topicData().add(new io.kroxylicious.kafka.common.message.ProduceRequestData.TopicProduceData()
                .setName(TOPIC)
                .setPartitionData(List.of(new io.kroxylicious.kafka.common.message.ProduceRequestData.PartitionProduceData().setRecords(records))));
        return request;
    }

    private static List<String> recordValues(io.kroxylicious.kafka.common.record.internal.BaseRecords records) {
        List<String> values = new ArrayList<>();
        java.util.stream.StreamSupport.stream(((io.kroxylicious.kafka.common.record.internal.Records) records).records().spliterator(), false)
                .forEach(record -> {
                    ByteBuffer value = record.value();
                    byte[] out = new byte[value.remaining()];
                    value.get(out);
                    values.add(new String(out, StandardCharsets.UTF_8));
                });
        return values;
    }

    @Test
    void applyToStepTransformsTheValueThroughTheNestedPayloadPlugin() {
        var filter = filter(config(new Then(null, null, List.of(valueUpperCase()), null)));
        var request = produceRequest(records("order-1", "ORDER-2"));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(io.kroxylicious.kafka.common.message.ProduceRequestData.class,
                        forwarded -> assertThat(recordValues(forwarded.topicData().valuesList().get(0).partitionData().get(0).records()))
                                .containsExactly("ORDER-1", "ORDER-2")));
    }

    @Test
    void batchAxisAndRecordPipelineComposeInOnePass() {
        var filter = filter(config(new Then(CompressionTarget.ZSTD, null, List.of(valueUpperCase()), null)));
        var request = produceRequest(records("a-b-c"));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(io.kroxylicious.kafka.common.message.ProduceRequestData.class,
                        forwarded -> {
                            io.kroxylicious.kafka.common.record.internal.BaseRecords out = forwarded.topicData().valuesList().get(0).partitionData().get(0).records();
                            var batches = new ArrayList<MutableRecordBatch>();
                            ((MemoryRecords) out).batches().forEach(batches::add);
                            assertThat(batches).allSatisfy(batch -> assertThat(batch.compressionType()).isEqualTo(CompressionType.ZSTD));
                            assertThat(recordValues(out)).containsExactly("A-B-C");
                        }));
    }

    @Test
    void nestedTemporaryPayloadFailureUnderRespondAnswersWithUnknownServerError() {
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "ApplyTo", new ApplyTo())
                .with(PayloadTransformService.class, "TempFailingPayload", tempFailingPayload());
        var config = new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.FAIL), null, null,
                List.of(new Manipulation(new When(Direction.INTO_CLUSTER, null, null),
                        new Then(null, null, List.of(valueViaTemporaryFailing()),
                                new ErrorPolicy(ErrorPolicy.Policy.RESPOND)))));
        var init = new RecordManipulation().initialize(context, config);
        var filter = new RecordManipulationFilter(init, INLINE);
        var request = produceRequest(records("boom-me"));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var mockContext = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, mockContext);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(io.kroxylicious.kafka.common.message.ProduceResponseData.class, response -> {
                    var topic = response.responses().stream()
                            .filter(t -> TOPIC.equals(t.name()))
                            .findFirst()
                            .orElseThrow(() -> new AssertionError("no topic " + TOPIC + " in response"));
                    var partition = topic.partitionResponses().getFirst();
                    assertThat(partition.errorCode()).isEqualTo(io.kroxylicious.kafka.common.protocol.Errors.UNKNOWN_SERVER_ERROR.code());
                    assertThat(partition.recordErrors()).isEmpty();
                }));
        var errors = Metrics.globalRegistry.find(ManipulationMetrics.ERRORS)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, "INTO_CLUSTER")
                .tag(ManipulationMetrics.POLICY_LABEL, "respond")
                .tag(ManipulationMetrics.CATEGORY_LABEL, "temporary")
                .counter();
        assertThat(errors).isNotNull();
        assertThat(errors.count()).isEqualTo(1.0);
    }

    @Test
    void nestedPayloadFailureFailsTheMessageAndCountsTheError() {
        var filter = filter(config(new Then(null, null, List.of(valueViaFailing()), null)));
        var request = produceRequest(records("boom-me"));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).failsWithin(Duration.ZERO);
        var errors = Metrics.globalRegistry.find(ManipulationMetrics.ERRORS)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, "INTO_CLUSTER")
                .tag(ManipulationMetrics.POLICY_LABEL, "fail")
                .tag(ManipulationMetrics.CATEGORY_LABEL, "permanent")
                .counter();
        assertThat(errors).isNotNull();
        assertThat(errors.count()).isEqualTo(1.0);
    }
}
