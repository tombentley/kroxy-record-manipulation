/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.IOException;
import java.io.UncheckedIOException;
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
 * Two or more manipulations matching the same produce-side topic: each manipulation's failure is scoped to its own
 * block, so a failing manipulation with {@code passthrough} contributes nothing without disabling the others.
 *
 * <p>Regression coverage for #25: before manipulation-as-block, a {@code passthrough} failure in one manipulation
 * discarded the edits of <em>every</em> manipulation matching the record — including redactions applied by a
 * manipulation configured later in the list (whose steps ran-but-contributed-nothing) and edits of manipulations
 * that had already run.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class MultiManipulationIT extends BaseIT {

    private static final String CARD_VALUE = """
            {"card":{"number":"4111111111111111","cvv":"123"}}""";
    private static final String TRACE_HEADER = "x-trace-id";
    private static final String TRACE_VALUE = "00-abc-01";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void passthroughInOneManipulationDoesNotDiscardTheOtherManipulationsRedaction(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(
                        Map.of(
                                "when", intoCluster(topic.name()),
                                "then", Map.of(
                                        "onError", Map.of("policy", "passthrough"),
                                        "steps", List.of(Map.of(
                                                "plugin", "ScriptedFailurePlugin",
                                                "config", Map.of("message", "injected failure"))))),
                        Map.of(
                                "when", intoCluster(topic.name()),
                                "then", Map.of("steps", List.of(Map.of(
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
                        JsonNode tree = readTree(record.value());
                        assertThat(tree.path("card").has("cvv"))
                                .as("the second manipulation's redaction must apply although the first failed")
                                .isFalse();
                        assertThat(tree.path("card").path("number").asText()).isEqualTo("4111111111111111");
                    });
        }
    }

    @Test
    void aFailingManipulationsEditsAreDiscardedButEarlierManipulationsEditsStand(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(
                        // runs first and succeeds: its header must survive
                        Map.of(
                                "when", intoCluster(topic.name()),
                                "then", Map.of("steps", List.of(Map.of(
                                        "plugin", "InjectHeader",
                                        "config", Map.of("key", TRACE_HEADER, "value", TRACE_VALUE))))),
                        // runs second and fails: its edits must be discarded, the failure absorbed by passthrough
                        Map.of(
                                "when", intoCluster(topic.name()),
                                "then", Map.of(
                                        "onError", Map.of("policy", "passthrough"),
                                        "steps", List.of(
                                                Map.of(
                                                        "plugin", "InjectHeader",
                                                        "config", Map.of("key", "x-failed-step", "value", "discarded")),
                                                Map.of(
                                                        "plugin", "ScriptedFailurePlugin",
                                                        "config", Map.of("message", "injected failure"))))),
                        // runs third and succeeds: applies on the record as of the start of the failed manipulation
                        Map.of(
                                "when", intoCluster(topic.name()),
                                "then", Map.of("steps", List.of(Map.of(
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
                        var first = record.headers().lastHeader(TRACE_HEADER);
                        assertThat(first)
                                .as("the successful manipulation before the failure must have its edits applied")
                                .isNotNull();
                        assertThat(new String(first.value(), java.nio.charset.StandardCharsets.UTF_8))
                                .isEqualTo(TRACE_VALUE);
                        assertThat(record.headers().lastHeader("x-failed-step"))
                                .as("the failed manipulation must contribute nothing")
                                .isNull();
                        JsonNode tree = readTree(record.value());
                        assertThat(tree.path("card").has("cvv"))
                                .as("the manipulation after the failure must apply on the record as of its start")
                                .isFalse();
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
