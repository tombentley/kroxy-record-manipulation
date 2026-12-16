/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.HashMap;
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
 * Fetch-side error policies end to end. A manipulation that fails on the fetch path is applied to every record
 * in the response; with the {@code drop} policy the failing record is excised from the response (siblings are
 * delivered), and with {@code passthrough} the failing record is delivered untouched. The produce side is left
 * alone, so the records are stored before any manipulation applies.
 *
 * <p>The failing record here is a value that does not parse as JSON: the payload-scope step fails it while the
 * JSON record beside it is masked — one fetch response, both policies exercised on the same data.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class FetchSideIT extends BaseIT {

    private static final String JSON_VALUE = """
            {"card":{"number":"4111111111111111","cvv":"123"}}""";
    private static final String NOT_JSON_VALUE = "this is not JSON";
    private static final ObjectMapper JSON = new ObjectMapper();

    private static Map<String, Object> fetchManipulation(String topic, String onErrorPolicy) {
        return Map.of(
                "onError", Map.of("policy", onErrorPolicy),
                "manipulations", List.of(Map.of(
                        "when", outOfCluster(topic),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", Map.of(
                                        "recordMember", "recordValue",
                                        "via", Map.of(
                                                "plugin", "JsonRemoveProperties",
                                                "config", Map.of("remove", List.of("$.card.cvv"))))))))));
    }

    @Test
    void dropPolicyExcisesTheFailingRecord(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(fetchManipulation(topic.name(), "drop"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "bad-key", NOT_JSON_VALUE)))
                    .succeedsWithin(Duration.ofSeconds(5));
            assertThat(producer.send(new ProducerRecord<>(topic.name(), "json-key", JSON_VALUE)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .as("the failing record is removed; the JSON record is delivered masked")
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("json-key");
                        assertThat(readTree(record.value()).path("card").has("cvv"))
                                .as("the JSON record must have been masked")
                                .isFalse();
                    });
        }
    }

    @Test
    void passthroughPolicyDeliversTheFailingRecordUnchanged(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(fetchManipulation(topic.name(), "passthrough"));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "bad-key", NOT_JSON_VALUE)))
                    .succeedsWithin(Duration.ofSeconds(5));
            assertThat(producer.send(new ProducerRecord<>(topic.name(), "json-key", JSON_VALUE)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records).hasSize(2);
            var byKey = new HashMap<String, String>();
            records.forEach(record -> byKey.put(record.key(), record.value()));
            assertThat(byKey.get("bad-key"))
                    .as("the failing record must be delivered untouched")
                    .isEqualTo(NOT_JSON_VALUE);
            assertThat(readTree(byKey.get("json-key")).path("card").has("cvv"))
                    .as("the JSON record must have been masked")
                    .isFalse();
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
