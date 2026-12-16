/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end checks for the header-injection plugin on the produce path, and for a produce-path pipeline that
 * composes an L1 (record-scope) header step with an L2 (payload-scope) step behind the {@code ApplyTo} bridge.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class InjectHeaderIT extends BaseIT {

    private static final String TRACE_HEADER = "x-trace-id";
    private static final String TRACE_VALUE = "00-abc-01";
    private static final String CARD_VALUE = """
            {"card":{"number":"4111111111111111","cvv":"123"}}""";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void producedRecordCarriesTheInjectedHeader(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "InjectHeader",
                                "config", Map.of("key", TRACE_HEADER, "value", TRACE_VALUE))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", "value")))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        var header = record.headers().lastHeader(TRACE_HEADER);
                        assertThat(header).as("the injected header must be visible to the consumer").isNotNull();
                        assertThat(new String(header.value(), StandardCharsets.UTF_8)).isEqualTo(TRACE_VALUE);
                    });
        }
    }

    @Test
    void producePathFoldComposesAHeaderStepAndAValueStep(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(
                                Map.of(
                                        "plugin", "InjectHeader",
                                        "config", Map.of("key", TRACE_HEADER, "value", TRACE_VALUE)),
                                Map.of(
                                        "plugin", "ApplyTo",
                                        "config", Map.of(
                                                "recordMember", "recordValue",
                                                "via", Map.of(
                                                        "plugin", "JsonRemoveProperties",
                                                        "config", Map.of("remove", List.of("$.card.cvv")))))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", CARD_VALUE)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.headers().lastHeader(TRACE_HEADER))
                                .as("the header step must have been applied")
                                .isNotNull();
                        JsonNode tree = readTree(record.value());
                        assertThat(tree.path("card").has("cvv"))
                                .as("the value step must have removed the cvv property")
                                .isFalse();
                        assertThat(tree.path("card").path("number").asText()).isEqualTo("4111111111111111");
                    });
        }
    }

    @Test
    void outOfClusterManipulationAppliesOnFetchNotOnProduce(KafkaCluster cluster, Topic topic) {
        // the manipulation only matches OUT_OF_CLUSTER records: the produced batch is stored verbatim and the
        // header appears when a consumer fetches through the proxy
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", outOfCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "InjectHeader",
                                "config", Map.of("key", TRACE_HEADER, "value", TRACE_VALUE))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", "value")))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        var header = record.headers().lastHeader(TRACE_HEADER);
                        assertThat(header).as("the header is injected by the fetch response path").isNotNull();
                        assertThat(new String(header.value(), StandardCharsets.UTF_8)).isEqualTo(TRACE_VALUE);
                    });
        }
    }

    private static JsonNode readTree(String value) {
        try {
            return JSON.readTree(value);
        }
        catch (IOException e) {
            throw new UncheckedIOException("value was not valid JSON: " + value, e);
        }
    }
}
