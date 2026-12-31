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
 * Produces a credit-card-shaped JSON record through the proxy with a manipulation that masks the card number and
 * removes the cvv, then consumes to prove the broker stored (and the consumer sees) the masked record.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class JsonMaskIT extends BaseIT {

    private static final String CREDIT_CARD = """
            {"type":"CREDIT_CARD","number":"4111111111111111","cvv":"123","amount":4200}""";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void creditCardValueIsMaskedOnProduce(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "JsonPatchApplication",
                                                "config", Map.of("patch", List.of(
                                                        Map.of("op", "replace", "path", "/number", "value", "0000000000000000"),
                                                        Map.of("op", "remove", "path", "/cvv"))))))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", CREDIT_CARD)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        JsonNode tree = readTree(record.value());
                        assertThat(tree.path("number").asText())
                                .as("the card number must be masked")
                                .isEqualTo("0000000000000000");
                        assertThat(tree.has("cvv"))
                                .as("the cvv must be gone")
                                .isFalse();
                        assertThat(tree.path("type").asText()).isEqualTo("CREDIT_CARD");
                        assertThat(tree.path("amount").asInt()).isEqualTo(4200);
                    });
        }
    }

    @Test
    void unrelatedTopicIsNotMasked(KafkaCluster cluster, Topic topic1, Topic topic2) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic1.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "JsonPropertyDeletion",
                                                "config", Map.of("remove", List.of("$.cvv")))))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic2.name(), "my-key", CREDIT_CARD)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic2.name());
            assertThat(records)
                    .singleElement()
                    .extracting(record -> readTree(record.value()).path("cvv").asText())
                    .as("a record on a topic the manipulation does not match must pass through untouched")
                    .isEqualTo("123");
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
