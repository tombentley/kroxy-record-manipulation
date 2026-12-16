/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import org.apache.kafka.clients.producer.ProducerConfig;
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
 * A manipulation with a batch-level ({@code compressionType}) edit: records are produced snappy-compressed by the
 * client, the filter re-encodes the batch as zstd, and the result must still be accepted by the broker and decoded
 * transparently by the consumer. The broker decodes the batch on the produce path (to validate it), so a broken
 * re-encode cannot pass this test unnoticed. Byte-level codec correctness is covered by the engine's unit tests;
 * what this proves is the whole path: snappy in → zstd out, end to end.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class RecompressionIT extends BaseIT {

    private static final int RECORD_COUNT = 25;

    @Test
    void snappilyProducedBatchIsRecompressedToZstd(KafkaCluster cluster, Topic topic) {
        var filter = manipulationFilter(Map.of(
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic.name()),
                        "then", Map.of("compressionType", "zstd")))));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Map.of(
                        ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy",
                        ProducerConfig.LINGER_MS_CONFIG, 10))) {

            var futures = IntStream.range(0, RECORD_COUNT)
                    .mapToObj(i -> producer.send(new ProducerRecord<>(topic.name(), "key-" + i, "value-" + i)))
                    .toList();
            producer.flush();
            futures.forEach(future -> assertThat(future).succeedsWithin(Duration.ofSeconds(5)));

            var records = consumeN(tester, topic.name(), RECORD_COUNT);
            assertThat(records)
                    .extracting(record -> record.key() + "=" + record.value())
                    .containsExactlyInAnyOrderElementsOf(
                            IntStream.range(0, RECORD_COUNT).mapToObj(i -> "key-" + i + "=value-" + i).toList());
        }
    }
}
