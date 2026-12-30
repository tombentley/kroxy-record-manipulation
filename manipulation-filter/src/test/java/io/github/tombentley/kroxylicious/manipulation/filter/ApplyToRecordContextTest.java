/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Manipulation;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Then;
import io.github.tombentley.kroxylicious.manipulation.filter.config.When;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.InjectHeader;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.InjectHeaderConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record context visible to a payload-scope step nested via {@code ApplyTo}: the topic, the partition
 * index and the client subject of the record being processed, and the headers as accumulated as of the step's
 * position in the pipeline — never the raw wire headers. Produce path; the fetch path feeds the same
 * work-item plumbing ({@code partitionData.partitionIndex()}).
 */
class ApplyToRecordContextTest {

    private static final Executor INLINE = Runnable::run;
    private static final String TOPIC = "orders";
    private static final int PARTITION = 7;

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

    /** A payload-scope step that records the context it was handed and passes its member through unchanged. */
    private static final class ContextProbe implements PayloadTransformService<Object> {

        record Recorded(String topic, Integer partition, Subject subject, List<HeaderView> headers) {}

        final List<Recorded> invocations = new ArrayList<>();

        @Override
        public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext context) {
            return (member, ctx) -> {
                invocations.add(new Recorded(ctx.topic(), ctx.partition(), ctx.subject(), ctx.headers()));
                return CompletableFuture.completedFuture(Result.value(member));
            };
        }
    }

    private static RecordManipulationConfig config(Then then) {
        return new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.FAIL), null, null,
                List.of(new Manipulation(new When(Direction.INTO_CLUSTER, null, null), then)));
    }

    private static StepConfig viaProbe() {
        return new StepConfig("ApplyTo",
                new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                        new ApplyToConfig.Via("ContextProbe", java.util.Map.of())));
    }

    private static StepConfig injectHeader(String key, String value) {
        return new StepConfig("InjectHeader", new InjectHeaderConfig(key, value, null, null));
    }

    private static RecordManipulationFilter filter(RecordManipulationConfig config, ContextProbe probe) {
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "ApplyTo", new ApplyTo())
                .with(RecordTransformService.class, "InjectHeader", new InjectHeader())
                .with(PayloadTransformService.class, "ContextProbe", probe);
        var init = new RecordManipulation().initialize(context, config);
        return new RecordManipulationFilter(init, INLINE);
    }

    private static io.kroxylicious.kafka.common.record.internal.Record record(int i, Header[] headers) {
        return io.kroxylicious.testing.filter.record.RecordTestUtils.record(i,
                io.kroxylicious.testing.filter.record.RecordTestUtils.DEFAULT_TIMESTAMP, null,
                ("order-" + i).getBytes(StandardCharsets.UTF_8), headers);
    }

    private static MemoryRecords records(Header[] headers) {
        return io.kroxylicious.testing.filter.record.RecordTestUtils.memoryRecords(List.of(record(0, headers)));
    }

    private static io.kroxylicious.kafka.common.message.ProduceRequestData produceRequest(MemoryRecords records) {
        var request = new io.kroxylicious.kafka.common.message.ProduceRequestData();
        request.topicData().add(new io.kroxylicious.kafka.common.message.ProduceRequestData.TopicProduceData()
                .setName(TOPIC)
                .setPartitionData(List.of(new io.kroxylicious.kafka.common.message.ProduceRequestData.PartitionProduceData()
                        .setIndex(PARTITION)
                        .setRecords(records))));
        return request;
    }

    private static io.kroxylicious.testing.filter.context.MockFilterContext mockContext(
                                                                                        io.kroxylicious.kafka.common.message.RequestHeaderData header,
                                                                                        io.kroxylicious.kafka.common.message.ProduceRequestData request,
                                                                                        io.kroxylicious.proxy.authentication.Subject authenticated) {
        return MockFilterContext.builder(header, request)
                .withAuthenticatedSubject(authenticated)
                .build();
    }

    @Test
    void nestedStepSeesTheTopicPartitionSubjectAndWireHeaders() {
        var probe = new ContextProbe();
        var filter = filter(config(new Then(null, null, List.of(viaProbe()), null)), probe);
        Header[] wire = { new RecordHeader("wire", "orig".getBytes(StandardCharsets.UTF_8)) };
        var request = produceRequest(records(wire));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = mockContext(header, request,
                new io.kroxylicious.proxy.authentication.Subject(new io.kroxylicious.proxy.authentication.User("alice")));

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(probe.invocations).hasSize(1);
        ContextProbe.Recorded recorded = probe.invocations.getFirst();
        assertThat(recorded.topic()).isEqualTo(TOPIC);
        assertThat(recorded.partition()).isEqualTo(PARTITION);
        assertThat(recorded.subject().principals()).extracting(Object::toString).anySatisfy(s -> assertThat(s).contains("alice"));
        assertThat(recorded.headers()).extracting(HeaderView::name).containsExactly("wire");
        HeaderView wireView = recorded.headers().getFirst();
        assertThat(wireView.value() == null ? null
                : io.kroxylicious.testing.filter.record.RecordTestUtils.asString(wireView.value())).isEqualTo("orig");
    }

    @Test
    void nestedStepSeesHeadersAsFoldedAsOfItsPositionInThePipeline() {
        var probe = new ContextProbe();
        var filter = filter(config(new Then(null, null,
                List.of(injectHeader("earlier", "prior-step"), viaProbe(), injectHeader("later", "later-step")),
                null)), probe);
        Header[] wire = { new RecordHeader("wire", "orig".getBytes(StandardCharsets.UTF_8)) };
        var request = produceRequest(records(wire));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = mockContext(header, request, io.kroxylicious.proxy.authentication.Subject.anonymous());

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(probe.invocations).hasSize(1);
        ContextProbe.Recorded recorded = probe.invocations.getFirst();
        assertThat(recorded.headers()).extracting(HeaderView::name).containsExactly("wire", "earlier");
    }

    @Test
    void nestedStepSeesTheAnonymousSubjectForAnonymousClients() {
        var probe = new ContextProbe();
        var filter = filter(config(new Then(null, null, List.of(viaProbe()), null)), probe);
        var request = produceRequest(records(new Header[0]));
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = mockContext(header, request, io.kroxylicious.proxy.authentication.Subject.anonymous());

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(probe.invocations).hasSize(1);
        assertThat(probe.invocations.getFirst().subject().isAnonymous()).isTrue();
    }

    @Test
    void outOfBandContextIsNullAndEmpty() {
        PayloadContext context = PayloadContext.simple();
        assertThat(context.topic()).isNull();
        assertThat(context.partition()).isNull();
        assertThat(context.subject()).isNull();
        assertThat(context.headers()).isEmpty();
    }

    @Test
    void headerViewExposesTheValueAsAReadOnlyBuffer() {
        Header[] wire = { new RecordHeader("k", "v".getBytes(StandardCharsets.UTF_8)), new RecordHeader("nullvalued", null) };
        var request = produceRequest(records(wire));
        var probe = new ContextProbe();
        var filter = filter(config(new Then(null, null, List.of(viaProbe()), null)), probe);
        var header = new io.kroxylicious.kafka.common.message.RequestHeaderData();
        var context = mockContext(header, request, io.kroxylicious.proxy.authentication.Subject.anonymous());

        var stage = filter.onProduceRequest(io.kroxylicious.kafka.common.message.ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        List<HeaderView> seen = probe.invocations.getFirst().headers();
        assertThat(seen).extracting(HeaderView::name).containsExactly("k", "nullvalued");
        assertThat(seen.get(0).value().isReadOnly()).isTrue();
        assertThat(seen.get(1).value()).isNull();
    }

}
