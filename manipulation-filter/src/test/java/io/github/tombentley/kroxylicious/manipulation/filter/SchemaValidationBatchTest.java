/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.testing.filter.assertj.MockFilterContextAssert;
import io.kroxylicious.testing.filter.context.MockFilterContext;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.Chain;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.FailOnNull;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.SchemaValidation;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ChainConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SchemaValidationConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A mixed conforming/non-conforming batch through the real filter pipeline, with the real plugin nested in
 * {@code ApplyTo}: the proxy's KIP-467 short-circuit names exactly the offending record's position within its
 * batch ({@code batchIndex}) in {@code recordErrors}. The client-visible surface of the same scenario is
 * covered by {@code SchemaValidationIT}; the indices themselves are not observable through the
 * Kafka client, so they are asserted here.
 */
class SchemaValidationBatchTest {

    private static final Header[] NO_HEADERS = new Header[0];
    private static final String TOPIC = "orders";
    private static final ErrorPolicy RESPOND = new ErrorPolicy(ErrorPolicy.Policy.RESPOND);

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), SchemaValidationSupport.compilers());
        registry.register(1, SchemaValidationSupport.AVRO_SCHEMA, "AVRO");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private RecordTransform configureValidatingValueStep() {
        return configurePlainValueValidation();
    }

    private RecordTransform configureGatedValidatingValueStep() {
        RecordInitializationContext context = gatedContext();
        ChainConfig.Step gate = new ChainConfig.Step("FailOnNull", null);
        ChainConfig.Step resolver = new ChainConfig.Step("SchemaResolution",
                new io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig(
                        "confluent", "registry", null, null, null));
        ChainConfig.Step reader = new ChainConfig.Step("ReadAvro",
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.ReadAvroConfig(null, null));
        ChainConfig.Step validator = new ChainConfig.Step("SchemaValidation",
                new SchemaValidationConfig(null));
        ApplyToConfig config = new ApplyToConfig(
                RecordMemberTarget.parse("recordValue"),
                new ApplyToConfig.Via("Chain", new ChainConfig(List.of(gate, resolver, reader, validator))));
        return new ApplyTo().configure(config, context);
    }

    private RecordTransform configurePlainValueValidation() {
        RecordInitializationContext context = new RecordInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                if (pluginClass == PayloadTransformService.class) {
                    return switch (implementationName) {
                        case "Chain" -> (P) new Chain();
                        case "SchemaResolution" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.frame.SchemaResolution();
                        case "ReadAvro" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ReadAvro();
                        case "SchemaValidation" -> (P) new SchemaValidation();
                        default -> throw new IllegalStateException("not used in these tests");
                    };
                }
                throw new IllegalStateException("not used in these tests");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException(
                            "no service named '" + instanceName + "'");
                }
                return serviceClass.cast(client);
            }
        };
        ApplyToConfig config = new ApplyToConfig(
                RecordMemberTarget.parse("recordValue"),
                new ApplyToConfig.Via("Chain", new ChainConfig(List.of(
                        new ChainConfig.Step("SchemaResolution",
                                new io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig(
                                        "confluent", "registry", null, null, null)),
                        new ChainConfig.Step("ReadAvro",
                                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.ReadAvroConfig(
                                        null, null)),
                        new ChainConfig.Step("SchemaValidation",
                                new SchemaValidationConfig(null))))));
        return new ApplyTo().configure(config, context);
    }

    private RecordInitializationContext gatedContext() {
        return new RecordInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                if (pluginClass == PayloadTransformService.class) {
                    return switch (implementationName) {
                        case "Chain" -> (P) new Chain();
                        case "FailOnNull" -> (P) new FailOnNull();
                        case "SchemaResolution" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.frame.SchemaResolution();
                        case "ReadAvro" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ReadAvro();
                        case "SchemaValidation" -> (P) new SchemaValidation();
                        default -> throw new PluginConfigurationException("no plugin named '" + implementationName + "'");
                    };
                }
                throw new IllegalStateException("not used in these tests");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException(
                            "no service named '" + instanceName + "'");
                }
                return serviceClass.cast(client);
            }
        };
    }

    @Test
    void aNullMemberInABatchIsAttributedToTheGateNotTheValidator() {
        List<Record> records = List.of(
                RecordTestUtils.record(0, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        SchemaValidationSupport.framed(1, SchemaValidationSupport.avroWidget("gadget", 1)), NO_HEADERS),
                RecordTestUtils.record(1, RecordTestUtils.DEFAULT_TIMESTAMP, (byte[]) null,
                        (byte[]) null, NO_HEADERS),
                RecordTestUtils.record(2, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        SchemaValidationSupport.framed(1, SchemaValidationSupport.avroWidget("gadget", 3)), NO_HEADERS));
        MemoryRecords batch = RecordTestUtils.memoryRecords(records);
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(TOPIC)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(0)
                        .setRecords(batch))));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var manipulation = new CompiledManipulation(Direction.INTO_CLUSTER, subject -> true, TOPIC::equals,
                null, null, RESPOND,
                List.of(new ConfiguredStep("SchemaValidation", configureGatedValidatingValueStep(), RESPOND)));
        var filter = new RecordManipulationFilter(new Init(List.of(manipulation), java.util.Map.of(), 50), Runnable::run);

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partition = response.responses().valuesList().getFirst().partitionResponses().getFirst();
                    assertThat(partition.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(partition.recordErrors()).hasSize(1);
                    assertThat(partition.recordErrors().getFirst().batchIndex()).isEqualTo(1);
                    // the gate failed the member first — the framing check never ran, and the failure names the gate
                    assertThat(partition.recordErrors().getFirst().batchIndexErrorMessage())
                            .contains("FailOnNull")
                            .doesNotContain("not in Confluent wire format");
                }));
    }

    @Test
    void mixedBatchShortCircuitsWithRecordErrorsNamingOnlyTheOffendingRecord() {
        List<Record> records = List.of(
                RecordTestUtils.record(0, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        SchemaValidationSupport.framed(1, SchemaValidationSupport.avroWidget("gadget", 1)), NO_HEADERS),
                RecordTestUtils.record(1, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        new byte[]{ 1, 2, 3 }, NO_HEADERS),
                RecordTestUtils.record(2, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        SchemaValidationSupport.framed(1, SchemaValidationSupport.avroWidget("gadget", 3)), NO_HEADERS));
        MemoryRecords batch = RecordTestUtils.memoryRecords(records);
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(TOPIC)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(0)
                        .setRecords(batch))));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var manipulation = new CompiledManipulation(Direction.INTO_CLUSTER, subject -> true, TOPIC::equals,
                null, null, RESPOND,
                List.of(new ConfiguredStep("SchemaValidation", configureValidatingValueStep(), RESPOND)));
        var filter = new RecordManipulationFilter(new Init(List.of(manipulation), java.util.Map.of(), 50), Runnable::run);

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partition = response.responses().valuesList().getFirst().partitionResponses().getFirst();
                    assertThat(partition.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(partition.recordErrors()).hasSize(1);
                    assertThat(partition.recordErrors().getFirst().batchIndex()).isEqualTo(1);
                    assertThat(partition.recordErrors().getFirst().batchIndexErrorMessage())
                            .contains("not in Confluent wire format");
                }));
    }
}
