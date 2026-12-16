/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A stage that fails, end to end. With the default ({@code fail}) policy the proxy closes the connection and
 * forwards nothing; with {@code respond} the proxy short-circuits the produce request with a KIP-467 response —
 * the broker never sees it and the client surfaces {@code INVALID_RECORD} — and with a temporary failure,
 * {@code UNKNOWN_SERVER_ERROR}. In every case nothing reaches the broker, so nothing is consumable afterwards.
 *
 * <p>The KIP-467 {@code recordErrors} entries (the offending record's position within its batch) are asserted by
 * the filter's unit tests; here the client-visible surface is what matters.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class FailClosedIT extends BaseIT {

    private static final String BOOM = "injected failure";
    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static Map<String, Object> failingManipulation(String topic, Map<String, Object> failureConfig) {
        return Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ScriptedFailurePlugin",
                                "config", failureConfig))))));
    }

    @Test
    void failPolicyClosesTheConnectionAndForwardsNothing(KafkaCluster cluster, Topic topic1, Topic topic2) {
        var filter = manipulationFilter(failingManipulation(topic1.name(), Map.of("message", BOOM)));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic1.name(), "my-key", "value"));
            assertThat(rejected).failsWithin(Duration.ofSeconds(10));

            // the proxy itself is unharmed: an unrelated topic still flows through
            var accepted = producer.send(new ProducerRecord<>(topic2.name(), "my-key", "value"));
            assertThat(accepted).succeedsWithin(Duration.ofSeconds(5));

            assertThat(consumeExpectingEmpty(tester, topic1.name()))
                    .as("nothing may reach the broker when a stage fails closed")
                    .isEmpty();
        }
    }

    @Test
    void respondPolicyShortCircuitsWithInvalidRecord(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ScriptedFailurePlugin",
                                "config", Map.of("message", BOOM))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", "value"));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeExpectingEmpty(tester, topic.name()))
                    .as("the broker never saw the request")
                    .isEmpty();
        }
    }

    @Test
    void respondPolicyTemporaryFailureYieldsUnknownServerError(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ScriptedFailurePlugin",
                                "config", Map.of("message", BOOM, "category", "temporary"))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", "value"));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(UnknownServerException.class);

            assertThat(consumeExpectingEmpty(tester, topic.name())).isEmpty();
        }
    }
}
