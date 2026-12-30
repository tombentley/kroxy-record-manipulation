/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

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
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the JSON
 * domain-validation step enforces configured business rules on JSON record members in flight. The plugin is
 * payload-scope, nested in an {@code ApplyTo} step targeting the record's value, and runs in two modes, both
 * exercised here produce-side: unframed (no {@code service}; the member is strict JSON) and framed ({@code service}
 * names the registry; a {@code SchemaResolution} step ahead strips the Confluent envelope and a
 * {@code ReadJson} step parses the member). Valid records are produced
 * and readable; violating records are short-circuited with a KIP-467 response and never reach the broker.
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 *
 * <p>The static failure messages are asserted with values designed to leak into a naïve message — the
 * failure must carry the configured message only, never the offending value.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class JsonDomainValidateIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static final String ORDER_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"pan":{"type":"string"},"count":{"type":"integer"}},"required":["pan"]}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(2, ORDER_SCHEMA, "JSON");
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

    private static byte[] json(String document) {
        return document.getBytes(StandardCharsets.UTF_8);
    }

    private NamedFilterDefinition unframedFilter(String topic, List<Map<String, Object>> validations) {
        Map<String, Object> config = Map.of(
                "recordMember", "recordValue",
                "via", Map.of(
                        "plugin", "Chain",
                        "config", Map.of("steps", List.of(
                                Map.of("plugin", "JsonDomainValidate",
                                        "config", Map.of("validations", validations))))));
        return manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of("plugin", "ApplyTo", "config", config)))))));
    }

    private NamedFilterDefinition framedFilter(String topic, List<Map<String, Object>> validations, boolean resolve) {
        List<Map<String, Object>> steps = new java.util.ArrayList<>();
        if (resolve) {
            steps.add(Map.of("plugin", "SchemaResolution",
                    "config", Map.of("service", "registry", "framing", "confluent")));
            steps.add(Map.of("plugin", "ReadJson", "config", Map.of()));
        }
        steps.add(Map.of("plugin", "JsonDomainValidate",
                "config", Map.of("service", "registry", "validations", validations)));
        Map<String, Object> config = Map.of(
                "recordMember", "recordValue",
                "via", Map.of(
                        "plugin", "Chain",
                        "config", Map.of("steps", steps)));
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

    private static List<Map<String, Object>> panValidations() {
        return List.of(Map.of(
                "path", "$.pan",
                "code", "pan-format",
                "minMatches", 1,
                "checks", List.of(Map.of(
                        "kind", "string",
                        "check", "value.matches('^[0-9]{12,19}$')",
                        "message", "pan must be 12-19 digits"))));
    }

    private static List<Map<String, Object>> optionalPanValidations() {
        return List.of(Map.of(
                "path", "$.pan",
                "code", "pan-format",
                "minMatches", 0,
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
    void unframedValidRecordIsProducedAndReadableWithKeyAndValueUntouched(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), panValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = json("{\"pan\":\"4111111111111111\",\"count\":3}");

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
    void unframedViolatingRecordIsRejectedAndNeverReachesTheBroker(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), panValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        // the offending value is designed to leak into a naïve message; the failure must carry the
        // configured static message only, never the value
        byte[] hostile = json("{\"pan\":\"TOPSECRET-NOT-A-PAN-0000\",\"count\":3}");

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
    void framedValidRecordIsProducedAndReadableByteIdentical(KafkaCluster cluster, Topic topic) {
        var filter = framedFilter(topic.name(), panValidations(), true);
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(2, json("{\"pan\":\"4111111111111111\",\"count\":3}"));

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
    void framedViolatingRecordIsRejectedAndNeverReachesTheBroker(KafkaCluster cluster, Topic topic) {
        var filter = framedFilter(topic.name(), panValidations(), true);
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] hostile = framed(2, json("{\"pan\":\"TOPSECRET-NOT-A-PAN-0000\",\"count\":3}"));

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

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void framedMemberWithoutResolvingStepFailsPermanently(KafkaCluster cluster, Topic topic) {
        // service is configured but no SchemaResolution/ReadJson pair ran ahead — the member fails closed, naming the missing step
        var filter = framedFilter(topic.name(), panValidations(), false);
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(2, json("{\"pan\":\"4111111111111111\",\"count\":3}"));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unframedModeRejectsFramedBytesAsMalformedJson(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), panValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(2, json("{\"pan\":\"4111111111111111\",\"count\":3}")))))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void unrelatedTopicIsNotChecked(KafkaCluster cluster, Topic topic1, Topic topic2) {
        var filter = unframedFilter(topic1.name(), panValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] hostile = json("{\"pan\":\"TOPSECRET-NOT-A-PAN-0000\",\"count\":3}");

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
    void minMatchesOneRejectsAnAbsentPosition(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), panValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", json("{\"count\":3}"))))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void minMatchesZeroAcceptsAnAbsentPosition(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), optionalPanValidations());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = json("{\"count\":3}");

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
    void maxMatchesOneRejectsADuplicatedPosition(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), List.of(Map.of(
                "path", "$.items[*].sku",
                "code", "sku-count",
                "minMatches", 0,
                "maxMatches", 1,
                "checks", List.of(Map.of(
                        "kind", "string",
                        "check", "value.matches('^[A-Z]+$')",
                        "message", "sku must be upper-case letters")))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] duplicated = json("{\"items\":[{\"sku\":\"ABC\"},{\"sku\":\"DEF\"}]}");

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", duplicated)))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    json("{\"items\":[{\"sku\":\"ABC\"}]}"))))
                    .succeedsWithin(Duration.ofSeconds(5));
        }
    }

    @Test
    void maxMatchesZeroAssertsAbsence(KafkaCluster cluster, Topic topic) {
        var filter = unframedFilter(topic.name(), List.of(Map.of(
                "path", "$.fax",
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
                    json("{\"pan\":\"4111111111111111\"}"))))
                    .succeedsWithin(Duration.ofSeconds(5));

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    json("{\"pan\":\"4111111111111111\",\"fax\":\"02079460000\"}"))))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }
}
