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
import java.util.concurrent.CopyOnWriteArrayList;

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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction.JsonRedaction;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the
 * {@code JsonRedaction} step masks the configured positions of JSON records in flight. Valid records are
 * produced with the stand-ins spliced verbatim (the framing id is unchanged, the positions outside the mask are
 * untouched — including the other member of the record); records that cannot be masked are short-circuited with
 * a KIP-467 response and never reach the broker.
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 *
 * <p>The two pipeline shapes are exercised produce-side: schemaless ({@code ReadJson} at the head of an unframed
 * pipeline, no registry anywhere) and framed ({@code SchemaResolution} + {@code ReadJson} ahead, a JSON Schema
 * registered in the mock registry). The dead-mask warning is observed in the proxy's logs: a selector that can
 * enumerate zero candidate positions against a closed schema logs one WARN per schema id and the record still
 * flows — the warning is best-effort, never an error.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class JsonRedactionIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String PAYMENT_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"id":{"type":"string"},"amount":{"type":"integer"},
               "card":{"type":"object",
                       "properties":{"number":{"type":"string"},"cvv":{"type":"string"},
                                     "holder":{"type":"string"},"expiry":{"type":"string"}},
                       "required":["number","cvv","holder","expiry"],"additionalProperties":false},
               "notes":{"type":["string","null"]},"meta":{"type":"object","additionalProperties":{"type":"string"}}},
             "required":["id","amount","card"],"additionalProperties":false}
            """;

    // the closed shape the dead-mask warning needs: an object whose properties are all listed, with no rest
    private static final String CLOSED_PAYMENT_SCHEMA = """
            {"type":"object",
             "properties":{"id":{"type":"string"},
                           "card":{"type":"object","additionalProperties":false,
                                   "properties":{"number":{"type":"string"},"cvv":{"type":"string"}},
                                   "required":["number","cvv"]}},
             "required":["id","card"],"additionalProperties":false}
            """;

    private static final String PAYMENT = """
            {"id":"P-1001","amount":12050,
             "card":{"number":"4111111111111111","cvv":"123","holder":"Ada Lovelace","expiry":"2029-12-31"},
             "notes":"leave at the gate","meta":{"region":"LHR","campaign":"spring-2026"}}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        registry.register(7, PAYMENT_SCHEMA, "JSON");
        registry.register(8, CLOSED_PAYMENT_SCHEMA, "JSON");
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

    private static JsonNode readTree(byte[] bytes) {
        try {
            return JSON.readTree(bytes);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<Map<String, Object>> masks() {
        return List.of(Map.of("path", "$.card.number", "with", "0000-0000-0000-0000"),
                Map.of("path", "$..cvv", "with", "000"));
    }

    private NamedFilterDefinition schemalessFilter(String topic, List<Map<String, Object>> masks) {
        return manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "Chain",
                                                "config", Map.of("steps", List.of(
                                                        Map.of("plugin", "ReadJson", "config", Map.of()),
                                                        Map.of("plugin", "JsonRedaction",
                                                                "config", Map.of("masks", masks)))))))))))));
    }

    private NamedFilterDefinition framedFilter(String topic, List<Map<String, Object>> masks) {
        return manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "Chain",
                                                "config", Map.of("steps", List.of(
                                                        Map.of("plugin", "SchemaResolution",
                                                                "config", Map.of("service", "registry", "framing", "confluent")),
                                                        Map.of("plugin", "ReadJson", "config", Map.of()),
                                                        Map.of("plugin", "JsonRedaction",
                                                                "config", Map.of("masks", masks)))))))))))));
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
    void schemalessRecordIsMaskedAndEverythingElseIsUntouched(KafkaCluster cluster, Topic topic) {
        var filter = schemalessFilter(topic.name(), masks());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = json(PAYMENT);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        JsonNode tree = readTree(record.value());
                        assertThat(tree.path("card").path("number").asText()).isEqualTo("0000-0000-0000-0000");
                        assertThat(tree.path("card").path("cvv").asText()).isEqualTo("000");
                        // the positions outside the mask are untouched
                        assertThat(tree.path("card").path("holder").asText()).isEqualTo("Ada Lovelace");
                        assertThat(tree.path("card").path("expiry").asText()).isEqualTo("2029-12-31");
                        assertThat(tree.path("id").asText()).isEqualTo("P-1001");
                        assertThat(tree.path("amount").asLong()).isEqualTo(12050);
                        assertThat(tree.path("notes").asText()).isEqualTo("leave at the gate");
                        assertThat(tree.path("meta").path("region").asText()).isEqualTo("LHR");
                        assertThat(tree.path("meta").path("campaign").asText()).isEqualTo("spring-2026");
                    });
        }
    }

    @Test
    void framedRecordIsMaskedUnderTheSameSchemaId(KafkaCluster cluster, Topic topic) {
        var filter = framedFilter(topic.name(), masks());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(7, json(PAYMENT));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        ByteBuffer frame = ByteBuffer.wrap(record.value());
                        assertThat(frame.get()).isZero(); // still the Confluent magic byte
                        assertThat(frame.getInt()).isEqualTo(7); // the framing id is unchanged by masking
                        byte[] payload = new byte[frame.remaining()];
                        frame.get(payload);
                        JsonNode tree = readTree(payload);
                        assertThat(tree.path("card").path("number").asText()).isEqualTo("0000-0000-0000-0000");
                        assertThat(tree.path("card").path("cvv").asText()).isEqualTo("000");
                        assertThat(tree.path("card").path("holder").asText()).isEqualTo("Ada Lovelace");
                        assertThat(tree.path("id").asText()).isEqualTo("P-1001");
                        assertThat(tree.path("amount").asLong()).isEqualTo(12050);
                        assertThat(tree.path("notes").asText()).isEqualTo("leave at the gate");
                        assertThat(tree.path("meta").path("region").asText()).isEqualTo("LHR");
                    });
        }
    }

    @Test
    void nonJsonValueIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = schemalessFilter(topic.name(), masks());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    json("this is not json at all")));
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
    void framedNonJsonPayloadIsRejectedWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = framedFilter(topic.name(), masks());
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(7, json("this is not json at all"))));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void memberTheReadStepNeverSawFailsPermanentlyNamingReadJson(KafkaCluster cluster, Topic topic) {
        // ApplyTo → Chain[JsonRedaction] with no ReadJson ahead — the member arrives as Payload.Bytes and the
        // plugin fails it permanently, naming the missing step
        var filter = manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "Chain",
                                                "config", Map.of("steps", List.of(
                                                        Map.of("plugin", "JsonRedaction",
                                                                "config", Map.of("masks", masks())))))))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", json(PAYMENT)));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void deadMaskAgainstAClosedSchemaWarnsOnceAndTheRecordStillFlows(KafkaCluster cluster, Topic topic) {
        // a selector that can enumerate zero candidate positions against the closed schema is worth a WARN, never
        // a failure: the record is produced, and the warning names the entry and the schema id
        List<Map<String, Object>> masks = List.of(Map.of("path", "$.card.pan", "with", "0000000000000000"));
        var filter = framedFilter(topic.name(), masks);
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(8, json("{\"id\":\"P-1001\",\"card\":{\"number\":\"4111111111111111\",\"cvv\":\"123\"}}"));

        WarnCapture capture = WarnCapture.attach();
        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        ByteBuffer frame = ByteBuffer.wrap(record.value());
                        assertThat(frame.get()).isZero();
                        assertThat(frame.getInt()).isEqualTo(8);
                        byte[] payload = new byte[frame.remaining()];
                        frame.get(payload);
                        // the mask matched nothing — the record is the one that was produced
                        assertThat(readTree(payload)).isEqualTo(readTree(json(
                                "{\"id\":\"P-1001\",\"card\":{\"number\":\"4111111111111111\",\"cvv\":\"123\"}}")));
                    });

            assertThat(capture.messages())
                    .as("the dead mask must log exactly one warning naming the entry and the schema id")
                    .filteredOn(m -> m.contains("masks[0]"))
                    .singleElement()
                    .satisfies(message -> {
                        assertThat(message).contains("schema id ContentId(8)");
                        assertThat(message).contains("$.card.pan");
                    });
        }
        finally {
            capture.detach();
        }
    }

    /**
     * Captures the WARN lines the JSON plugins log, so the best-effort dead-mask warning is asserted end to end.
     * Attached for the duration of one test; the proxy runs in-process, so its log events pass through this JVM's
     * log4j2 configuration.
     */
    private static final class WarnCapture {

        private static final String PLUGINS_LOGGER = JsonRedaction.class.getName();

        private final org.apache.logging.log4j.core.config.LoggerConfig loggerConfig;
        private final org.apache.logging.log4j.core.appender.AbstractAppender appender;
        private final CopyOnWriteArrayList<String> messages = new CopyOnWriteArrayList<>();

        private WarnCapture() {
            org.apache.logging.log4j.core.LoggerContext context = (org.apache.logging.log4j.core.LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
            org.apache.logging.log4j.core.config.Configuration configuration = context.getConfiguration();
            this.appender = new org.apache.logging.log4j.core.appender.AbstractAppender(
                    "json-redaction-it-capture", null, null, true, null) {
                @Override
                public void append(org.apache.logging.log4j.core.LogEvent event) {
                    messages.add(event.getMessage().getFormattedMessage());
                }
            };
            this.appender.start();
            this.loggerConfig = new org.apache.logging.log4j.core.config.LoggerConfig(
                    PLUGINS_LOGGER, org.apache.logging.log4j.Level.WARN, true);
            this.loggerConfig.addAppender(appender, org.apache.logging.log4j.Level.WARN, null);
            configuration.addLogger(PLUGINS_LOGGER, this.loggerConfig);
            context.updateLoggers();
        }

        static WarnCapture attach() {
            return new WarnCapture();
        }

        List<String> messages() {
            return List.copyOf(messages);
        }

        void detach() {
            org.apache.logging.log4j.core.LoggerContext context = (org.apache.logging.log4j.core.LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
            context.getConfiguration().removeLogger(PLUGINS_LOGGER);
            context.updateLoggers();
            appender.stop();
        }
    }
}
