/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.Serdes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the {@code Deframe}
 * head of a payload pipeline strips framing once, the schema identity rides the payload, and the boundary
 * re-frames (or leaves the member alone, or rewrites the framing header).
 *
 * <p>Covered: the magic-byte family and the header family (value bytes on the wire are exactly the payload; the
 * id header is present exactly once and byte-identical); deframe-only and deframe+validate pipelines; malformed
 * framing fail-closed; header-framed key and value in one record; and the proxy's re-encode being byte-identical
 * for an unedited Avro member.</p>
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class DeframeIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[{"name":"name","type":"string"},{"name":"count","type":"int"}]}
            """;

    private static final String JSON_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"name":{"type":"string"}},"required":["name"]}
            """;

    private static final byte[] ID_1 = new byte[]{ 0, 0, 0, 1 };
    private static final byte[] ID_2 = new byte[]{ 0, 0, 0, 2 };

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(1, AVRO_SCHEMA, "AVRO");
        registry.register(2, JSON_SCHEMA, "JSON");
        registry.register(5, AVRO_SCHEMA, "AVRO");
    }

    @AfterEach
    void tearDown() {
        registry.close();
    }

    private static byte[] framed(int schemaId, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(5 + payload.length);
        buffer.put((byte) 0x00);
        buffer.putInt(schemaId);
        buffer.put(payload);
        return buffer.array();
    }

    private static byte[] avroWidget(String name, int count) {
        Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("name", new org.apache.avro.util.Utf8(name));
        record.put("count", count);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private Map<String, Object> config(String topic, List<Map<String, Object>> manipulations, String onErrorPolicy) {
        return Map.of(
                "onError", Map.of("policy", onErrorPolicy),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", manipulations);
    }

    private static Map<String, Object> manipulation(String topic, List<Map<String, Object>> steps) {
        return Map.of(
                "when", intoCluster(topic),
                "then", Map.of("steps", steps));
    }

    private static Map<String, Object> applyTo(String member, Map<String, Object> via) {
        return Map.of(
                "plugin", "ApplyTo",
                "config", Map.of(
                        "recordMember", member,
                        "via", via));
    }

    private static Map<String, Object> chain(Map<String, Object>... steps) {
        return Map.of(
                "plugin", "Chain",
                "config", Map.of("steps", List.of(steps)));
    }

    private static Map<String, Object> deframe(String framing) {
        return Map.of("plugin", "Deframe",
                "config", framing.equals("confluent")
                        ? Map.of("service", "registry", "framing", "confluent")
                        : Map.of("service", "registry", "framing", "header", "idHeader", "__value_schema_id"));
    }

    private static final Map<String, Object> VALIDATE = Map.of("plugin", "SchemaRegistryValidate", "config", Map.of("service", "registry"));

    private ConsumerRecords<String, byte[]> consumeBytes(io.kroxylicious.testing.integration.tester.KroxyliciousTester tester,
                                                         String topic) {
        try (var consumer = tester.consumer(Serdes.String(), Serdes.ByteArray(), Map.of(
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(Duration.ofSeconds(10));
        }
    }

    private ConsumerRecords<String, byte[]> consumeBytesExpectingEmpty(io.kroxylicious.testing.integration.tester.KroxyliciousTester tester,
                                                                       String topic) {
        try (var consumer = tester.consumer(Serdes.String(), Serdes.ByteArray(), Map.of(
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(Duration.ofSeconds(3));
        }
    }

    private static List<org.apache.kafka.common.header.Header> valueIdHeader(byte[] id) {
        return List.of(new RecordHeader("__value_schema_id", id));
    }

    // --- magic-byte framing ---

    @Test
    void aConfluentFramedRecordPassesAndReadsBackByteIdentically(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("confluent"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records).singleElement().satisfies(record -> assertThat(record.value()).isEqualTo(value));
        }
    }

    @Test
    void aConfluentFramedRecordWithAMalformedFrameIsRejected(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("confluent"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    new byte[]{ 0, 0, 0 })); // shorter than the framing header
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void aDeframeOnlyPipelineRejectsAnAvroMemberThatDoesNotConform(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        Map.of("plugin", "Deframe",
                                "config", Map.of("service", "registry", "framing", "confluent")))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, avroWidget("gadget", 7)))))
                    .succeedsWithin(Duration.ofSeconds(5));

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, new byte[]{ 1, 2, 3 })));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    // --- header framing ---

    @Test
    void aHeaderFramedRecordPassesWithValueBytesAndHeaderByteIdentical(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("header"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = avroWidget("gadget", 7);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), null, "my-key", value, valueIdHeader(ID_1))))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records).singleElement().satisfies(record -> {
                assertThat(record.value()).isEqualTo(value); // the wire bytes are exactly the payload
                assertThat(record.headers().headers("__value_schema_id")).hasSize(1);
                assertThat(record.headers().lastHeader("__value_schema_id").value()).containsExactly(ID_1);
            });
        }
    }

    @Test
    void aHeaderFramedRecordWithAWrongLengthIdHeaderIsRejected(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("header"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), null, "my-key",
                    avroWidget("gadget", 7), valueIdHeader(new byte[]{ 0, 1 })));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void aMagicByteFramedRecordOnAHeaderPipelineFailsClosed(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("header"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), null, "my-key",
                    framed(1, avroWidget("gadget", 7)), valueIdHeader(ID_1)));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void headerFramedKeyAndHeaderFramedValueAreDeframedIndependently(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(
                        applyTo("recordKey", Map.of(
                                "plugin", "Chain",
                                "config", Map.of("steps", List.of(
                                        Map.of("plugin", "Deframe",
                                                "config", Map.of("service", "registry", "framing", "header", "idHeader", "__key_schema_id")),
                                        VALIDATE)))),
                        applyTo("recordValue", chain(deframe("header"), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), null,
                    avroWidget("gadget", 7), avroWidget("gadget", 9),
                    List.of(new RecordHeader("__key_schema_id", ID_1),
                            new RecordHeader("__value_schema_id", ID_1)))))
                    .succeedsWithin(Duration.ofSeconds(5));

            // a non-conformant key is rejected even though the value is conforming
            var rejected = producer.send(new ProducerRecord<>(topic.name(), null,
                    new byte[]{ 1, 2, 3 }, avroWidget("gadget", 9),
                    List.of(new RecordHeader("__key_schema_id", ID_1),
                            new RecordHeader("__value_schema_id", ID_1))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    // --- byte fidelity ---

    @Test
    void aReframedMemberRoundTripsWithTheTargetIdOnTheWire(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(deframe("confluent"),
                                Map.of("plugin", "Reframe",
                                        "config", Map.of("service", "registry", "targetId", 5)),
                                VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            // the member re-encoded byte-identically under the target id — only the id bytes differ
            assertThat(records).singleElement()
                    .satisfies(record -> assertThat(record.value()).isEqualTo(framed(5, avroWidget("gadget", 7))));
        }
    }

    @Test
    void aHeaderFramedRecordWithAJsonPayloadPassesByteIdentical(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manipulation(topic.name(), List.of(applyTo("recordValue",
                        chain(Map.of("plugin", "Deframe",
                                "config", Map.of("service", "registry", "framing", "header", "idHeader", "__value_schema_id")),
                                Map.of("plugin", "SchemaRegistryValidate",
                                        "config", Map.of("service", "registry", "treeType", "jackson2"))))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = "{ \"name\" : \"gadget\" }".getBytes(StandardCharsets.UTF_8);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), null, "my-key", value, valueIdHeader(ID_2))))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records).singleElement().satisfies(record -> {
                assertThat(record.value()).isEqualTo(value); // whitespace kept: unedited JSON keeps its exact bytes
                assertThat(record.headers().headers("__value_schema_id")).hasSize(1);
                assertThat(record.headers().lastHeader("__value_schema_id").value()).containsExactly(ID_2);
            });
        }
    }
}
