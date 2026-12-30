/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.serialization.Serdes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the
 * {@code AvroMask} step masks the configured positions of Confluent-framed Avro records in flight.
 * Valid records are produced with the masked bytes on the wire (framing id unchanged, everything
 * outside the mask untouched — including the other member of the record); records that cannot be
 * masked are short-circuited with a KIP-467 response and never reach the broker.
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class AvroMaskIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[
              {"name":"pan","type":"string"},
              {"name":"note","type":["null","string"],"default":null}
            ]}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(1, AVRO_SCHEMA, "AVRO");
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

    private static byte[] avroWidget(String pan, String note) {
        Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("pan", pan);
        record.put("note", note);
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

    private static GenericRecord decode(byte[] framed) {
        try {
            Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
            ConfluentFraming.Frame frame = ConfluentFraming.require(ByteBuffer.wrap(framed));
            assertThat(frame.schemaId()).isEqualTo(1); // the framing id is unchanged by masking
            ByteBuffer payload = frame.payload();
            byte[] bytes = new byte[payload.remaining()];
            payload.duplicate().get(bytes);
            return new GenericDatumReader<GenericRecord>(schema)
                    .read(null, DecoderFactory.get().binaryDecoder(bytes, null));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private NamedFilterDefinition maskingFilter(String topic) {
        return maskingFilterWith(topic, "recordValue",
                List.of(Map.of("path", "$.pan", "with", "0000-0000-0000-0000")), "respond");
    }

    private NamedFilterDefinition maskingFilterWith(String topic, String member, List<Map<String, Object>> masks,
                                                    String onErrorPolicy) {
        List<Map<String, Object>> steps = List.of(Map.of(
                "plugin", "ApplyTo",
                "config", Map.of(
                        "recordMember", member,
                        "via", Map.of(
                                "plugin", "Chain",
                                "config", Map.of("steps", List.of(
                                        Map.of("plugin", "SchemaResolution",
                                                "config", Map.of("service", "registry", "framing", "confluent")),
                                        Map.of("plugin", "ReadAvro", "config", Map.of()),
                                        Map.of("plugin", "AvroMask",
                                                "config", Map.of("service", "registry", "masks", masks))))))));
        return manipulationFilter(Map.of(
                "onError", Map.of("policy", onErrorPolicy),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", steps)))));
    }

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

    @Test
    void maskedRecordIsProducedAndConsumedThroughTheProxy(KafkaCluster cluster, Topic topic) {
        var filter = maskingFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("4111111111111111", "left at the gate"));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        // the unrelated member is untouched, byte for byte
                        assertThat(record.key()).isEqualTo("my-key");
                        GenericRecord decoded = decode(record.value());
                        assertThat(decoded.get("pan")).hasToString("0000-0000-0000-0000");
                        assertThat(decoded.get("note")).hasToString("left at the gate");
                    });
        }
    }

    @Test
    void maskedAndUnmaskedMembersAreBothHandledInOneRecord(KafkaCluster cluster, Topic topic) {
        // two masks: pan is masked, note is left alone — one pass over the tree, one re-encode
        var filter = maskingFilterWith(topic.name(), "recordValue",
                List.of(Map.of("path", "$.pan", "with", "0000-0000-0000-0000"),
                        Map.of("path", "$.note", "with", "left behind")),
                "respond");
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("4111111111111111", "left at the gate"));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            assertThat(consumeBytes(tester, topic.name()))
                    .singleElement()
                    .satisfies(record -> {
                        GenericRecord decoded = decode(record.value());
                        assertThat(decoded.get("pan")).hasToString("0000-0000-0000-0000");
                        assertThat(decoded.get("note")).hasToString("left behind");
                    });
        }
    }

    @Test
    void nonConformingAvroRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = maskingFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, new byte[]{ 1, 2, 3 })));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name()))
                    .as("the broker never saw the request")
                    .isEmpty();
        }
    }

    @Test
    void unknownSchemaIdIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = maskingFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(987654, avroWidget("4111111111111111", "left at the gate"))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unframedRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = maskingFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            // a bare Avro payload with no Confluent framing — the resolving/read steps at the head fail it closed
            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    avroWidget("4111111111111111", "left at the gate")));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unmaskableRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        // a mask whose literal cannot coerce to the position type fails the member permanently
        var filter = maskingFilterWith(topic.name(), "recordValue",
                List.of(Map.of("path", "$.pan", "with", 42)),
                "respond");
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, avroWidget("4111111111111111", "left at the gate"))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }
}
