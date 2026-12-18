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

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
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
 * End-to-end checks for the presence model of the {@code ApplyTo} bridge: an absent member (a tombstone here)
 * transits the pipeline and the outcome follows from plugin composition — the default passes it through
 * byte-identical, a {@code FailOnNull} gate fails it permanently, a {@code RemoveMemberOnNull} gate clears the
 * targeted member (every occurrence of a named header, valued and null-valued), and a {@code SynthesizeIfNull}
 * gate materializes a value that the rest of the pipeline then transforms.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class ApplyToPresenceIT extends BaseIT {

    private static final Map<String, Object> NO_RETRY_PRODUCER = Map.of(
            ProducerConfig.RETRIES_CONFIG, 0,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
            ProducerConfig.LINGER_MS_CONFIG, 0);

    private static Map<String, Object> applyTo(String topic, String recordMember, List<Map<String, Object>> viaSteps) {
        return applyToFilter(topic, recordMember, viaSteps, Map.of());
    }

    private static Map<String, Object> applyToFilter(String topic, String recordMember,
                                                     List<Map<String, Object>> viaSteps,
                                                     Map<String, Object> extraConfig) {
        Map<String, Object> config = new java.util.HashMap<>(extraConfig);
        config.put("manipulations", List.of(Map.of(
                "when", intoCluster(topic),
                "then", Map.of("steps", List.of(Map.of(
                        "plugin", "ApplyTo",
                        "config", Map.of(
                                "recordMember", recordMember,
                                "via", Map.of(
                                        "plugin", "Chain",
                                        "config", Map.of("steps", viaSteps)))))))));
        return config;
    }

    private static Map<String, Object> step(String plugin, Object config) {
        if (config == null) {
            return Map.of("plugin", plugin);
        }
        return Map.of("plugin", plugin, "config", config);
    }

    @Test
    void tombstoneTransitsUnchangedByDefault(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(applyTo(topic.name(), "recordValue",
                List.of(step("UpperCasePayload", null))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", (String) null)))
                    .as("a tombstone passes through when no stage opts in to presence handling")
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        assertThat(record.value()).isNull();
                    });
        }
    }

    @Test
    void tombstoneFailsWithFailOnNullGate(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(applyToFilter(topic.name(), "recordValue",
                List.of(step("FailOnNull", null), step("UpperCasePayload", null)),
                Map.of("onError", Map.of("policy", "respond"))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(NO_RETRY_PRODUCER)) {

            var rejected = producer.send(new ProducerRecord<>(topic.name(), "my-key", (String) null));
            assertThat(rejected)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableThat()
                    .withCauseInstanceOf(InvalidRecordException.class);

            assertThat(consumeExpectingEmpty(tester, topic.name()))
                    .as("the fail-closed gate leaves nothing on the topic")
                    .isEmpty();
        }
    }

    @Test
    void clearRemovesValuedAndNullValuedOccurrencesOfTheNamedHeader(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(applyTo(topic.name(), "headersWithKey(x-thing)",
                List.of(step("RemoveMemberOnNull", null))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        ProducerRecord<String, String> record = new ProducerRecord<>(topic.name(), "my-key", "value");
        record.headers()
                .add("x-thing", null)
                .add("x-thing", "abc".getBytes(StandardCharsets.UTF_8))
                .add("x-keep", "keep".getBytes(StandardCharsets.UTF_8));

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(record)).succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(consumed -> {
                        assertThat(consumed.headers().headers("x-thing"))
                                .as("every occurrence with the name is removed — valued and null-valued")
                                .isEmpty();
                        assertThat(consumed.headers().lastHeader("x-keep")).isNotNull();
                    });
        }
    }

    @Test
    void clearOnAZeroByteValueTombstonesIt(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(applyTo(topic.name(), "recordValue",
                List.of(step("RemoveMemberOnNull", Map.of("match", List.of("null", "empty"))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        // a zero-byte value is a member that exists: with match [null, empty] the gate clears it,
        // and the bridge maps the clear to a tombstone
        ProducerRecord<String, String> record = new ProducerRecord<>(topic.name(), "my-key", "");

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(record)).succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(consumed -> assertThat(consumed.value()).isNull());
        }
    }

    @Test
    void synthesizeIfNullMaterializesAValueThePipelineThenTransforms(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(applyTo(topic.name(), "recordValue",
                List.of(step("SynthesizeIfNull", Map.of("value", "backfill")),
                        step("UpperCasePayload", null))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer()) {

            assertThat(producer.send(new ProducerRecord<>(topic.name(), "my-key", (String) null)))
                    .succeedsWithin(Duration.ofSeconds(5));

            var records = consumeAll(tester, topic.name());
            assertThat(records)
                    .singleElement()
                    .satisfies(record -> {
                        assertThat(record.key()).isEqualTo("my-key");
                        assertThat(record.value())
                                .as("the synthesized member is transformed by the downstream stage (uppercased)")
                                .isEqualTo("BACKFILL");
                    });
        }
    }
}
