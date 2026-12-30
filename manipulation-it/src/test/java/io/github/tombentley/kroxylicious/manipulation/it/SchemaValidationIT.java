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
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.header.internals.RecordHeader;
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
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the validation
 * pipeline — {@code SchemaResolution} (framing, schema resolution), a read step, then {@code SchemaValidation}
 * (conformance) — enforces Confluent wire framing and schema conformance on records in flight. The steps are
 * payload-scope, nested in an {@code ApplyTo} step targeting the record's value (or key).
 * Valid records are produced and readable; non-conforming records are short-circuited with a KIP-467
 * response and never reach the broker; a registry outage surfaces as a retriable
 * {@code UNKNOWN_SERVER_ERROR}.
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 *
 * <p>Two limits are pinned end to end: a mixed batch is short-circuited as a whole (the offending
 * record fails with {@code INVALID_RECORD}; sibling records in the batch fail with the batch itself;
 * nothing reaches the broker — the KIP-467 {@code recordErrors} indices are asserted in
 * {@code manipulation-filter}'s pipeline test), and a record whose schema id arrives in a
 * <em>header</em> (Confluent's header framing) is rejected by <em>this</em> pipeline — it is configured
 * for the magic-byte envelope, under {@code respond} with {@code INVALID_RECORD}, under {@code fail}
 * with a dropped connection — never forwarded. Header-framed records are supported as a first-class
 * framing family via {@code SchemaResolution} with {@code framing: header}; see {@code SchemaResolutionIT}.</p>
 *
 * <p>Tombstones (absent members) pass through by default; a
 * {@code Chain[FailOnNull, SchemaResolution, ReadAvro, SchemaValidation]}
 * — the fail-closed spelling — rejects them under {@code respond} with {@code INVALID_RECORD}, before the
 * resolver (or its registry) ever sees the member.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class SchemaValidationIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    // both records are produced before linger elapses, so they accumulate into one batch
    private static final Map<String, Object> NO_RETRY_BATCHED_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 1_000);

    private static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[{"name":"name","type":"string"},{"name":"count","type":"int"}]}
            """;

    private static final String JSON_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"name":{"type":"string"}},"required":["name"]}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(1, AVRO_SCHEMA, "AVRO");
        registry.register(2, JSON_SCHEMA, "JSON");
        registry.register(3, "syntax = \"proto3\";", "PROTOBUF");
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
        record.put("name", name);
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

    private NamedFilterDefinition validationFilter(String topic) {
        return validationFilterWith(topic, List.of("recordValue"), "respond", "avro");
    }

    private NamedFilterDefinition jsonValidationFilter(String topic) {
        return validationFilterWith(topic, List.of("recordValue"), "respond", "json");
    }

    private static List<Map<String, Object>> pipelineSteps(String format) {
        return switch (format) {
            case "avro" -> List.of(
                    Map.of("plugin", "SchemaResolution",
                            "config", Map.of("service", "registry", "framing", "confluent")),
                    Map.of("plugin", "ReadAvro", "config", Map.of()),
                    Map.of("plugin", "SchemaValidation",
                            "config", Map.of()));
            case "json" -> List.of(
                    Map.of("plugin", "SchemaResolution",
                            "config", Map.of("service", "registry", "framing", "confluent")),
                    Map.of("plugin", "ReadJson", "config", Map.of()),
                    Map.of("plugin", "SchemaValidation",
                            "config", Map.of()));
            default -> throw new IllegalArgumentException("unknown format: " + format);
        };
    }

    private NamedFilterDefinition validationFilterWith(String topic, List<String> recordMembers, String onErrorPolicy) {
        return validationFilterWith(topic, recordMembers, onErrorPolicy, "avro");
    }

    private NamedFilterDefinition validationFilterWith(String topic, List<String> recordMembers, String onErrorPolicy, String format) {
        List<Map<String, Object>> steps = recordMembers.stream()
                .map(member -> Map.<String, Object> of(
                        "plugin", "ApplyTo",
                        "config", Map.of(
                                "recordMember", member,
                                "via", Map.of(
                                        "plugin", "Chain",
                                        "config", Map.of("steps", pipelineSteps(format))))))
                .toList();
        return manipulationFilter(config(topic, steps, onErrorPolicy));
    }

    /** The fail-closed spelling: a FailOnNull gate precedes the validator in the same Chain. */
    private NamedFilterDefinition gatedValidationFilter(String topic, String onErrorPolicy) {
        List<Map<String, Object>> steps = List.of(Map.of(
                "plugin", "ApplyTo",
                "config", Map.of(
                        "recordMember", "recordValue",
                        "via", Map.of(
                                "plugin", "Chain",
                                "config", Map.of("steps", List.of(
                                        Map.of("plugin", "FailOnNull"),
                                        Map.of("plugin", "SchemaResolution",
                                                "config", Map.of("service", "registry", "framing", "confluent")),
                                        Map.of("plugin", "ReadAvro", "config", Map.of()),
                                        Map.of("plugin", "SchemaValidation", "config", Map.of())))))));
        return manipulationFilter(config(topic, steps, onErrorPolicy));
    }

    private Map<String, Object> config(String topic, List<Map<String, Object>> steps, String onErrorPolicy) {
        return Map.of(
                "onError", Map.of("policy", onErrorPolicy),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", steps))));
    }

    private static ProducerRecord<String, byte[]> headerFramedRecord(String topic) {
        // a record whose schema id arrives in a header (Confluent's header framing) carries an
        // unframed payload; the plugin does not read headers, so the record fails closed
        return new ProducerRecord<>(topic, null, "my-key",
                "unframed payload".getBytes(StandardCharsets.UTF_8),
                List.of(new RecordHeader("schema-id", "1".getBytes(StandardCharsets.UTF_8))));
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
    void validAvroRecordIsProducedAndReadable(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> assertThat(record.value()).isEqualTo(value));
        }
    }

    @Test
    void nonConformingAvroRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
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
    void validJsonRecordIsProducedAndReadable(KafkaCluster cluster, Topic topic) {
        var filter = jsonValidationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(2, "{\"name\":\"gadget\"}".getBytes(StandardCharsets.UTF_8));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> assertThat(record.value()).isEqualTo(value));
        }
    }

    @Test
    void nonConformingJsonRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = jsonValidationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, "{\"name\":42}".getBytes(StandardCharsets.UTF_8))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unknownSchemaIdIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(987654, avroWidget("gadget", 7))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unsupportedSchemaTypeIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(3, "whatever".getBytes(StandardCharsets.UTF_8))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void registryOutageYieldsUnknownServerError(KafkaCluster cluster, Topic topic) {
        registry.registerRaw(4, 500, "{\"error_code\":500}");
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(4, avroWidget("gadget", 7))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(UnknownServerException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void tombstoneValueIsProduced(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", (byte[]) null)))
                    .as("tombstones carry no bytes to validate and must pass through")
                    .succeedsWithin(Duration.ofSeconds(5));
        }
    }

    @Test
    void tombstoneValueWithFailOnNullGateIsRejected(KafkaCluster cluster, Topic topic) {
        var filter = gatedValidationFilter(topic.name(), "respond");
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", (byte[]) null));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void keyAndValueAreValidatedIndependentlyThroughSeparateApplyToSteps(KafkaCluster cluster, Topic topic) {
        var filter = validationFilterWith(topic.name(), List.of("recordKey", "recordValue"), "respond");
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            // both framed and conforming: passes
            assertThat(producer.send(new ProducerRecord<>(topic.name(),
                    framed(1, avroWidget("gadget", 7)),
                    framed(1, avroWidget("gadget", 9)))))
                    .succeedsWithin(Duration.ofSeconds(5));

            // a non-conforming value is rejected even though the key is conforming
            var rejected = producer.send(new ProducerRecord<>(topic.name(),
                    framed(1, avroWidget("gadget", 7)),
                    "not a framed value".getBytes(StandardCharsets.UTF_8)));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            // a non-conforming key is rejected even though the value would frame fine
            var keyRejected = producer.send(new ProducerRecord<>(topic.name(),
                    "not a framed key".getBytes(StandardCharsets.UTF_8),
                    framed(1, avroWidget("gadget", 7))));
            assertThat(keyRejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            var records = consumeBytes(tester, topic.name());
            assertThat(records).hasSize(1);
        }
    }

    @Test
    void mixedBatchIsShortCircuitedAndNothingReachesTheBroker(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] goodValue = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_BATCHED_PRODUCER)) {

            // both records accumulate into one batch (linger); the proxy short-circuits it as a whole
            var good = producer.send(new ProducerRecord<>(topic.name(), "good-key", goodValue));
            var bad = producer.send(new ProducerRecord<>(topic.name(), "bad-key", new byte[]{ 1, 2, 3 }));

            assertThat(bad)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
            // KIP-467: siblings in a short-circuited batch fail with the batch itself — not with
            // InvalidRecordException, which is reserved for the offending record
            try {
                good.get(5, java.util.concurrent.TimeUnit.SECONDS);
                org.assertj.core.api.Assertions.fail("expected the sibling record to fail with the short-circuited batch");
            }
            catch (java.util.concurrent.ExecutionException e) {
                assertThat(e.getCause())
                        .isInstanceOf(org.apache.kafka.common.KafkaException.class)
                        .isNotInstanceOf(InvalidRecordException.class);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            catch (java.util.concurrent.TimeoutException e) {
                org.assertj.core.api.Assertions.fail(
                        "the sibling record's producer future did not complete within 5s of the rejected batch", e);
            }

            assertThat(consumeBytesExpectingEmpty(tester, topic.name()))
                    .as("the broker never saw the batch")
                    .isEmpty();
        }
    }

    @Test
    void headerFramedRecordIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = validationFilter(topic.name());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(headerFramedRecord(topic.name()));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void headerFramedRecordWithOnErrorFailClosesTheConnection(KafkaCluster cluster, Topic topic) {
        var filter = validationFilterWith(topic.name(), List.of("recordValue"), "fail");
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(headerFramedRecord(topic.name()));
            assertThat(rejected).failsWithin(Duration.ofSeconds(10));

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }
}
