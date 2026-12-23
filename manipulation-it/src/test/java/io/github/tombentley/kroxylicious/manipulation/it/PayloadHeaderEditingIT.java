/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerRecord;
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
 * End-to-end checks for header editing from payload scope: a payload-scope step nested behind {@code ApplyTo}
 * appends a header on the produce path (outer audit stamp, inner signature stamp), and the consume path,
 * configured in the reverse of the produce order, strips them with {@code removeLastHeader} — the coherent
 * unwind for append-produced headers (stacked instances compose LIFO). The member bytes round-trip untouched.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class PayloadHeaderEditingIT extends BaseIT {

    private static Map<String, Object> applyToStep(String key, String value, boolean strip) {
        return Map.of(
                "plugin", "ApplyTo",
                "config", Map.of(
                        "recordMember", "recordValue",
                        "via", Map.of(
                                "plugin", "HeaderStamp",
                                "config", strip
                                        ? Map.of("key", key, "strip", true)
                                        : Map.of("key", key, "value", value))));
    }

    private static Map<String, Object> produceManipulation(String topic) {
        return Map.of(
                "when", intoCluster(topic),
                "then", Map.of("steps", List.of(
                        // outer: audit stamps first, then the inner signing step stamps after it
                        applyToStep("x-audit", "audit-1", false),
                        applyToStep("x-signature", "sig-1", false))));
    }

    private static Map<String, Object> consumeManipulation(String topic) {
        return Map.of(
                "when", outOfCluster(topic),
                "then", Map.of("steps", List.of(
                        // the consume path is configured in the reverse of the produce order:
                        // strip the inner (last-appended) stamp first, then the outer one
                        applyToStep("x-signature", null, true),
                        applyToStep("x-audit", null, true))));
    }

    @Test
    void producePathStampsTheHeadersInCallOrder(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of("manipulations", List.of(produceManipulation(topic.name()))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", "hello payload editing")))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        assertThat(record.value()).isEqualTo("hello payload editing");
                        var names = new java.util.ArrayList<String>();
                        record.headers().forEach(header -> names.add(header.key()));
                        assertThat(names).containsExactly("x-audit", "x-signature");
                        assertThat(new String(record.headers().lastHeader("x-audit").value(), StandardCharsets.UTF_8))
                                .isEqualTo("audit-1");
                        assertThat(new String(record.headers().lastHeader("x-signature").value(), StandardCharsets.UTF_8))
                                .isEqualTo("sig-1");
                    });
        }
    }

    @Test
    void lifoConfiguredConsumePathUnwindsTheStampsAndTheValueRoundTrips(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(produceManipulation(topic.name()), consumeManipulation(topic.name()))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", "hello payload editing")))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.value()).isEqualTo("hello payload editing");
                        var names = new java.util.ArrayList<String>();
                        record.headers().forEach(header -> names.add(header.key()));
                        // both stamps are gone — the reverse-configured consume path unwound them LIFO
                        assertThat(names).doesNotContain("x-audit", "x-signature");
                    });
        }
    }
}
