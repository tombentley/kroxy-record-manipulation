/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;

import io.github.tombentley.kroxylicious.manipulation.testplugins.LatencyPlugin;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A tiny inflight budget against a scripted-slow plugin: while the gated record holds the budget, a second produce
 * (a different manipulation, on a different topic, so it provably reaches the filter) cannot be granted any
 * capacity and is detained — the producing client simply sees a slower produce, nothing is failed. Once the gate
 * is released, both records flow, and the proxy is unharmed.
 *
 * <p>The manipulation on topic A gates the record inside the pipeline via {@link LatencyPlugin}; the record value is
 * large (2 KB) so its reservation exceeds the configured budget — an oversized reservation is admitted only when
 * the pool is idle, which is what throttles B behind it. The manipulation on topic B applies a fast payload step,
 * so B's only obstacle is the budget.</p>
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class BudgetThrottleIT extends BaseIT {

    private static final String GATE_ID_PREFIX = "budget-throttle-";
    private static final String BIG_VALUE = "a".repeat(2000);

    @Test
    void saturatedBudgetThrottlesTheSecondProduceUntilTheFirstIsReleased(KafkaCluster cluster, Topic topicA,
                                                                         Topic topicB) {
        String gateId = GATE_ID_PREFIX + UUID.randomUUID();
        var filter = manipulationFilter(Map.of(
                "resourceControl", Map.of(
                        "inflightBudgetBytes", "1Ki",
                        "compressionRatio", 1.0,
                        "outputToInputSizeRatio", 1.0),
                "manipulations", List.of(
                        Map.of(
                                "when", intoCluster(topicA.name()),
                                "then", Map.of("steps", List.of(Map.of(
                                        "plugin", "LatencyPlugin",
                                        "config", Map.of("id", gateId))))),
                        Map.of(
                                "when", intoCluster(topicB.name()),
                                "then", Map.of("steps", List.of(Map.of(
                                        "plugin", "ApplyTo",
                                        "config", Map.of(
                                                "recordMember", "recordValue",
                                                "via", Map.of("plugin", "UpperCasePayload")))))))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producerA = tester.producer(Map.of(ProducerConfig.LINGER_MS_CONFIG, 0));
                var producerB = tester.producer(Map.of(ProducerConfig.LINGER_MS_CONFIG, 0))) {

            var futureA = producerA.send(new ProducerRecord<>(topicA.name(), "key", BIG_VALUE));
            // the pipeline for A is holding the record; the budget is reserved for the whole produce operation
            await().atMost(Duration.ofSeconds(10)).until(() -> LatencyPlugin.isArmed(gateId));

            var futureB = producerB.send(new ProducerRecord<>(topicB.name(), "key", "b"));
            // bounded wait: while A holds the budget, B cannot make progress. This is the throttle — the client
            // sees an inflated produce latency, not a failure. (The bound only passes spuriously if B has not
            // reached the proxy at all within 2 seconds, which a loopback produce does not do.)
            assertThatThrownBy(() -> futureB.get(2, TimeUnit.SECONDS))
                    .isInstanceOf(TimeoutException.class);

            assertThat(LatencyPlugin.release(gateId)).isTrue();
            assertThat(futureA).succeedsWithin(Duration.ofSeconds(10));
            assertThat(futureB).succeedsWithin(Duration.ofSeconds(10));

            // the proxy is unharmed: a fresh produce flows immediately once the budget is available
            var futureC = producerB.send(new ProducerRecord<>(topicB.name(), "key", "done"));
            assertThat(futureC).succeedsWithin(Duration.ofSeconds(5));

            var recordsA = consumeAll(tester, topicA.name());
            assertThat(recordsA)
                    .singleElement()
                    .extracting(ConsumerRecord::value)
                    .isEqualTo(BIG_VALUE);
            var recordsB = consumeN(tester, topicB.name(), 2);
            assertThat(recordsB)
                    .extracting(ConsumerRecord::value)
                    .containsExactly("B", "DONE");
        }
        finally {
            // never leak a gate; idempotent
            LatencyPlugin.release(gateId);
        }
    }
}
