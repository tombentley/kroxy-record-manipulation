/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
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

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the Avro
 * domain-validation step enforces configured business rules on Confluent-framed Avro records in flight.
 * The plugin is payload-scope, nested in an {@code ApplyTo} step targeting the record's value.
 * Valid records are produced and readable; violating records are short-circuited with a KIP-467 response
 * and never reach the broker; a zero-candidate configuration poisons the artifact permanently; an entry
 * with {@code minMatches: 1} rejects a record whose path matches nothing.
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 *
 * <p>The static failure messages are asserted with values designed to leak into a naïve message — the
 * failure must carry the configured message only, never the offending value.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class AvroDomainValidateIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static final String CARD_SCHEMA = """
            {"type":"record","name":"Card","fields":[
              {"name":"pan","type":"string"},
              {"name":"count","type":"int"}]}
            """;

    private static final String ENVELOPE_SCHEMA = """
            {"type":"record","name":"Envelope","fields":[
              {"name":"attrs","type":{"type":"map","values":"string"}}]}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(1, CARD_SCHEMA, "AVRO");
        registry.register(2, ENVELOPE_SCHEMA, "AVRO");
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

    private static byte[] card(String pan, int count) {
        Schema schema = new Schema.Parser().parse(CARD_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("pan", new org.apache.avro.util.Utf8(pan));
        record.put("count", count);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    private static byte[] envelope(Map<String, String> attrs) {
        Schema schema = new Schema.Parser().parse(ENVELOPE_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("attrs", attrs);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    private NamedFilterDefinition validationFilter(String topic, List<Map<String, Object>> validations) {
        Map<String, Object> config = Map.of(
                "recordMember", "recordValue",
                "via", Map.of(
                        "plugin", "Chain",
                        "config", Map.of("steps", List.of(
                                Map.of("plugin", "SchemaResolution",
                                        "config", Map.of("service", "registry", "framing", "confluent")),
                                Map.of("plugin", "ReadAvro", "config", Map.of()),
                                Map.of("plugin", "AvroDomainValidate",
                                        "config", Map.of(
                                                "service", "registry",
                                                "validations", validations))))));
        return manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of("plugin", "ApplyTo", "config", config)))))));
    }

    private static List<Map<String, Object>> cardValidations() {
        return List.of(Map.of(
                "path", "$.pan",
                "code", "pan-format",
                "minMatches", 1,
                "checks", List.of(Map.of(
                        "kind", "string",
                        "check", "value.matches('^[0-9]{12,19}$')",
                        "message", "pan must be 12-19 digits"))));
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
    void validRecordIsProducedAndReadableWithKeyAndValueUntouched(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name(), cardValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, card("4111111111111111", 3));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        assertThat(record.value()).isEqualTo(value);
                    });
        }
    }

    @Test
    void violatingRecordIsRejectedAndNeverReachesTheBroker(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name(), cardValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        // the offending value is designed to leak into a naïve message; the failure must carry the
        // configured static message only, never the value
        byte[] hostile = framed(1, card("TOPSECRET-NOT-A-PAN-0000", 3));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", hostile));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class)
                    .satisfies(cause -> {
                        if (cause.getMessage() != null) {
                            assertThat(cause.getMessage()).doesNotContain("TOPSECRET");
                        }
                    });

            assertThat(consumeBytesExpectingEmpty(tester, topic.name()))
                    .as("the broker never saw the request")
                    .isEmpty();
        }
    }

    @Test
    void unrelatedTopicIsNotChecked(KafkaCluster cluster, Topic topic1, Topic topic2) {
        var filter = validationFilter(topic1.name(), cardValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] hostile = framed(1, card("TOPSECRET-NOT-A-PAN-0000", 3));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic2.name(), "my-key", hostile)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic2.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> assertThat(record.value()).isEqualTo(hostile));
        }
    }

    @Test
    void zeroCandidateConfigurationPoisonsTheArtifactForEveryRecord(KafkaCluster cluster, Topic topic) {
        // $.nope matches nothing in the Card schema — every record under this artifact fails, forever
        var filter = validationFilter(topic.name(), List.of(Map.of(
                "path", "$.nope",
                "code", "never-matches",
                "minMatches", 0,
                "checks", List.of(Map.of(
                        "kind", "string",
                        "check", "true",
                        "message", "nope must hold")))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var first = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, card("4111111111111111", 1))));
            assertThat(first)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            var second = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, card("4111111111111111", 2))));
            assertThat(second)
                    .as("the poison verdict is cached per artifact; every record under it fails identically")
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void minMatchesOneRejectsARecordWhosePathMatchesNothing(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name(), List.of(Map.of(
                "path", "$.attrs.needed",
                "code", "needed-key",
                "minMatches", 1,
                "checks", List.of(Map.of(
                        "kind", "string",
                        "check", "true",
                        "message", "the needed key must be present")))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, envelope(Map.of()))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, envelope(Map.of("needed", "present"))))))
                    .succeedsWithin(Duration.ofSeconds(5));
        }
    }

    @Test
    void maxMatchesZeroAssertsAbsence(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name(), List.of(Map.of(
                "path", "$.attrs.fax",
                "code", "no-fax",
                "minMatches", 0,
                "maxMatches", 0,
                "checks", List.of(Map.of(
                        "kind", "any",
                        "check", "false",
                        "message", "fax is never permitted")))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, envelope(Map.of("name", "x"))))))
                    .succeedsWithin(Duration.ofSeconds(5));

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, envelope(Map.of("fax", "02079460000"))))))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }
}
