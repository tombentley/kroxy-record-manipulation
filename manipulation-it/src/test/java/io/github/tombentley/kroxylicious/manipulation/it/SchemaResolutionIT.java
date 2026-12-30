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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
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
import org.junit.jupiter.api.io.TempDir;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End to end, against a real (in-VM) Kafka cluster and a real in-process Kroxylicious proxy: the
 * {@code SchemaResolution} head of a payload pipeline attaches the configured schema's identity, and the
 * record transits byte-identical when nothing edits it.
 *
 * <p>Covered: a file-configured AVRO schema in a registryless pipeline (no {@code services:} section anywhere
 * in the configuration); a registry-reference schema ({@code schema: { service, contentId }}) probed at
 * startup and resolved at record time against the in-process mock registry; a header-framed member's id
 * header rewriting uniformly across duplicate occurrences; and the framed pipelines end to end — magic-byte and
 * header families, the read step, validation, and re-framing to a target id (value bytes on the wire exactly the
 * payload for header framing; the id header present exactly once, byte-identical).</p>
 *
 * <p>The mock registry is an in-process HTTP server ({@link MockRegistry}); no Docker is required.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class SchemaResolutionIT extends BaseIT {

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

    private static byte[] framed(int schemaId, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(5 + payload.length);
        buffer.put((byte) 0x00);
        buffer.putInt(schemaId);
        buffer.put(payload);
        return buffer.array();
    }

    private static Map<String, Object> resolution(String framing) {
        return Map.of("plugin", "SchemaResolution",
                "config", framing.equals("confluent")
                        ? Map.of("service", "registry", "framing", "confluent")
                        : Map.of("service", "registry", "framing", "header", "idHeader", "__value_schema_id"));
    }

    private static final Map<String, Object> VALIDATE = Map.of("plugin", "SchemaValidation", "config", Map.of());

    @TempDir
    Path tempDir;

    private MockRegistry registry;

    @BeforeEach
    void startRegistry() {
        registry = MockRegistry.start();
        registry.register(1, AVRO_SCHEMA, "AVRO");
        registry.register(2, JSON_SCHEMA, "JSON");
        registry.register(5, AVRO_SCHEMA, "AVRO");
    }

    @AfterEach
    void stopRegistry() {
        registry.close();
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

    private static Map<String, Object> manip(String topic, List<Map<String, Object>> steps) {
        return Map.of(
                "when", intoCluster(topic),
                "then", Map.of("steps", steps));
    }

    private ConsumerRecords<String, byte[]> consumeBytes(io.kroxylicious.testing.integration.tester.KroxyliciousTester tester,
                                                         String topic) {
        try (var consumer = tester.consumer(Serdes.String(), Serdes.ByteArray(), Map.of(
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(java.time.Duration.ofSeconds(10));
        }
    }

    private byte[] avroWidget(String name, int count) {
        Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("name", new org.apache.avro.util.Utf8(name));
        record.put("count", count);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = org.apache.avro.io.EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private Path writeSchemaFile() {
        try {
            Path file = tempDir.resolve("widget.avsc");
            Files.writeString(file, AVRO_SCHEMA);
            return file;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void aFileConfiguredPipelineRunsWithNoRegistryAnywhere(KafkaCluster cluster, Topic topic) {
        Path schemaFile = writeSchemaFile();
        Map<String, Object> resolution = Map.of("plugin", "SchemaResolution",
                "config", Map.of("schema", Map.of(
                        "file", schemaFile.toAbsolutePath().toString(),
                        "rawType", "AVRO",
                        "compiler", "AvroSchemaCompiler")));
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(manip(topic.name(),
                        List.of(applyTo("recordValue", chain(resolution)))))));
        // no services: section — no registry anywhere in the configuration
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = avroWidget("gadget", 7);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> assertThat(record.value()).containsExactly(value));
        }
    }

    @Test
    void aRegistryReferenceResolvesEndToEnd(KafkaCluster cluster, Topic topic) {
        Map<String, Object> resolution = Map.of("plugin", "SchemaResolution",
                "config", Map.of("schema", Map.of(
                        "service", "registry",
                        "contentId", 1)));
        var filter = manipulationFilter(Map.of(
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(manip(topic.name(),
                        List.of(applyTo("recordValue", chain(resolution)))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = avroWidget("gadget", 7);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> assertThat(record.value()).containsExactly(value));
        }
    }

    @Test
    void aHeaderFramedMemberRoundTripsWithAUniformlyRewrittenDuplicateHeader(KafkaCluster cluster, Topic topic) {
        Map<String, Object> resolution = Map.of("plugin", "SchemaResolution",
                "config", Map.of(
                        "framing", "header",
                        "service", "registry",
                        "idHeader", "__value_schema_id"));
        var filter = manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "services", List.of(Map.of(
                        "name", "registry",
                        "type", "SchemaRegistryClientFactory",
                        "config", Map.of("url", registry.baseUrl()))),
                "manipulations", List.of(manip(topic.name(),
                        List.of(applyTo("recordValue", chain(resolution)))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = avroWidget("gadget", 7);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var record = new ProducerRecord<>(topic.name(), "my-key", value);
            record.headers().add(new RecordHeader("__value_schema_id", new byte[]{ 0, 0, 0, 1 }));
            record.headers().add(new RecordHeader("__value_schema_id", new byte[]{ 0, 0, 0, 9 })); // stale duplicate
            assertThat(producer.send(record)).succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(consumed -> {
                        assertThat(consumed.value()).containsExactly(value); // byte fidelity, no frame
                        List<Integer> ids = new java.util.ArrayList<>();
                        for (org.apache.kafka.common.header.Header header : consumed.headers()) {
                            if (header.key().equals("__value_schema_id")) {
                                ids.add(java.nio.ByteBuffer.wrap(header.value()).getInt());
                            }
                        }
                        assertThat(ids).containsExactly(1, 1); // every occurrence rewritten uniformly
                    });
        }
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

    private static List<org.apache.kafka.common.header.Header> valueIdHeader(byte[] id) {
        return List.of(new RecordHeader("__value_schema_id", id));
    }

    private ConsumerRecords<String, byte[]> consumeBytesExpectingEmpty(io.kroxylicious.testing.integration.tester.KroxyliciousTester tester,
                                                                       String topic) {
        try (var consumer = tester.consumer(Serdes.String(), Serdes.ByteArray(), Map.of(
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            consumer.subscribe(Set.of(topic));
            return consumer.poll(java.time.Duration.ofSeconds(3));
        }
    }

    // --- the framed pipelines, end to end ---

    @Test
    void aMagicByteFramedRecordPassesAndReadsBackByteIdentically(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("confluent"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records).singleElement().satisfies(record -> assertThat(record.value()).isEqualTo(value));
        }
    }

    @Test
    void aMagicByteFramedRecordWithAMalformedFrameIsRejected(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("confluent"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    new byte[]{ 0, 0, 0 })); // shorter than the framing header
            assertThat(rejected)
                    .failsWithin(java.time.Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void aReadOnlyPipelineRejectsAnAvroMemberThatDoesNotConform(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("confluent"), Map.of("plugin", "ReadAvro", "config", Map.of())))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, avroWidget("gadget", 7)))))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key",
                    framed(1, new byte[]{ 1, 2, 3 })));
            assertThat(rejected)
                    .failsWithin(java.time.Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void aHeaderFramedRecordPassesWithValueBytesAndHeaderByteIdentical(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("header"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = avroWidget("gadget", 7);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), null, "my-key", value, valueIdHeader(ID_1))))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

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
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("header"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), null, "my-key",
                    avroWidget("gadget", 7), valueIdHeader(new byte[]{ 0, 1 })));
            assertThat(rejected)
                    .failsWithin(java.time.Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeBytesExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }

    @Test
    void aMagicByteFramedRecordOnAHeaderPipelineFailsClosed(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("header"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), null, "my-key",
                    framed(1, avroWidget("gadget", 7)), valueIdHeader(ID_1)));
            assertThat(rejected)
                    .failsWithin(java.time.Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void headerFramedKeyAndHeaderFramedValueAreResolvedIndependently(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(
                        applyTo("recordKey", Map.of(
                                "plugin", "Chain",
                                "config", Map.of("steps", List.of(
                                        Map.of("plugin", "SchemaResolution",
                                                "config", Map.of("service", "registry", "framing", "header", "idHeader", "__key_schema_id")),
                                        Map.of("plugin", "ReadAvro", "config", Map.of()),
                                        VALIDATE)))),
                        applyTo("recordValue", chain(resolution("header"), Map.of("plugin", "ReadAvro", "config", Map.of()), VALIDATE))))),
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
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            // a non-conformant key is rejected even though the value is conforming
            var rejected = producer.send(new ProducerRecord<>(topic.name(), null,
                    new byte[]{ 1, 2, 3 }, avroWidget("gadget", 9),
                    List.of(new RecordHeader("__key_schema_id", ID_1),
                            new RecordHeader("__value_schema_id", ID_1))));
            assertThat(rejected)
                    .failsWithin(java.time.Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);
        }
    }

    @Test
    void aReframedMemberRoundTripsWithTheTargetIdOnTheWire(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("confluent"),
                                Map.of("plugin", "ReadAvro", "config", Map.of()),
                                Map.of("plugin", "Reframe",
                                        "config", Map.of("targetService", "registry", "targetId", 5)),
                                VALIDATE))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = framed(1, avroWidget("gadget", 7));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", value)))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            // the member re-encoded byte-identically under the target id — only the id bytes differ
            assertThat(records).singleElement()
                    .satisfies(record -> assertThat(record.value()).isEqualTo(framed(5, avroWidget("gadget", 7))));
        }
    }

    @Test
    void aHeaderFramedJsonMemberPassesByteIdentical(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(config(topic.name(), List.of(
                manip(topic.name(), List.of(applyTo("recordValue",
                        chain(resolution("header"),
                                Map.of("plugin", "ReadJson", "config", Map.of()),
                                Map.of("plugin", "SchemaValidation",
                                        "config", Map.of("treeType", "jackson2"))))))),
                "respond"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());
        byte[] value = "{ \"name\" : \"gadget\" }".getBytes(StandardCharsets.UTF_8);

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Serdes.String(), Serdes.ByteArray(), NO_RETRY_PRODUCER)) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), null, "my-key", value, valueIdHeader(ID_2))))
                    .succeedsWithin(java.time.Duration.ofSeconds(5));

            var records = consumeBytes(tester, topic.name());
            assertThat(records).singleElement().satisfies(record -> {
                assertThat(record.value()).isEqualTo(value); // whitespace kept: unedited JSON keeps its exact bytes
                assertThat(record.headers().headers("__value_schema_id")).hasSize(1);
                assertThat(record.headers().lastHeader("__value_schema_id").value()).containsExactly(ID_2);
            });
        }
    }
}
