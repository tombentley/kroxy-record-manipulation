/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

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

import io.github.tombentley.kroxylicious.manipulation.filter.CompiledManipulation;
import io.github.tombentley.kroxylicious.manipulation.filter.ConfiguredStep;
import io.github.tombentley.kroxylicious.manipulation.filter.Init;
import io.github.tombentley.kroxylicious.manipulation.filter.RecordManipulationFilter;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A mixed conforming/non-conforming batch through the real filter pipeline, with the real plugin: the
 * proxy's KIP-467 short-circuit names exactly the offending record's position within its batch
 * ({@code batchIndex}) in {@code recordErrors}. The client-visible surface of the same scenario is
 * covered by {@code SchemaRegistryEnforceIT}; the indices themselves are not observable through the
 * Kafka client, so they are asserted here.
 */
class SchemaRegistryEnforceBatchTest {

    private static final Header[] NO_HEADERS = new Header[0];
    private static final String TOPIC = "orders";
    private static final ErrorPolicy RESPOND = new ErrorPolicy(ErrorPolicy.Policy.RESPOND);

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), TestSupport.compilers());
        registry.register(1, TestSupport.AVRO_SCHEMA, "AVRO");
        registry.register(2, TestSupport.JSON_SCHEMA, "JSON");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private RecordTransform configureEnforcer() {
        RecordInitializationContext context = new RecordInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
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
        return new SchemaRegistryEnforce()
                .configure(new SchemaRegistryEnforce.Config("registry", null, null), context);
    }

    @Test
    void mixedBatchShortCircuitsWithRecordErrorsNamingOnlyTheOffendingRecord() {
        List<Record> records = List.of(
                RecordTestUtils.record(0, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        TestSupport.framed(1, TestSupport.avroWidget("gadget", 1)), NO_HEADERS),
                RecordTestUtils.record(1, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        new byte[]{ 1, 2, 3 }, NO_HEADERS),
                RecordTestUtils.record(2, RecordTestUtils.DEFAULT_TIMESTAMP, null,
                        TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"}")), NO_HEADERS));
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
                List.of(new ConfiguredStep("SchemaRegistryEnforce", configureEnforcer(), RESPOND)));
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
