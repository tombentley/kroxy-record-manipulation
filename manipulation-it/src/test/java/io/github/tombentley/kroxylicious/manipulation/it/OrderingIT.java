/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.it;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.junit5ext.KafkaClusterExtension;
import io.kroxylicious.testing.kafka.junit5ext.Topic;
import io.kroxylicious.testing.kafka.junit5ext.TopicPartitions;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Records produced to several partitions traverse the proxy's asynchronous pipeline (each record is an independent
 * unit of work); the partition's record order — a Kafka invariant — must survive. Each record's value is
 * uppercased by a payload-scope step behind the {@code ApplyTo} bridge, which also proves every record made it
 * through the pipeline rather than being passed around it.
 */
@ExtendWith(KafkaClusterExtension.class)
@Tag("integration")
class OrderingIT extends BaseIT {

    private static final int PARTITIONS = 3;
    private static final int RECORDS_PER_PARTITION = 10;
    private static final int TOTAL = PARTITIONS * RECORDS_PER_PARTITION;

    @Test
    void perPartitionOrderSurvivesThePipeline(KafkaCluster cluster, @TopicPartitions(PARTITIONS) Topic topic) {
        var manipulation = Map.<String, Object> of(
                "when", intoCluster(topic.name()),
                "then", Map.of("steps", List.of(Map.of(
                        "plugin", "ApplyTo",
                        "config", Map.of(
                                "recordMember", "recordValue",
                                "via", Map.of("plugin", "UpperCasePayload"))))));
        var filter = manipulationFilter(Map.of("manipulations", List.of(manipulation)));
        var config = proxy(cluster)
                .addToFilterDefinitions(filter)
                .addToDefaultFilters(filter.name());

        try (var tester = kroxyliciousTester(config);
                var producer = tester.producer(Map.of(
                        ProducerConfig.LINGER_MS_CONFIG, 0,
                        ProducerConfig.BATCH_SIZE_CONFIG, 4096))) {

            var expected = new TreeMap<Integer, List<String>>();
            for (int partition = 0; partition < PARTITIONS; partition++) {
                expected.put(partition, new ArrayList<>());
            }
            for (int i = 0; i < TOTAL; i++) {
                int partition = i % PARTITIONS;
                String value = "record-" + i;
                expected.get(partition).add(value.toUpperCase(Locale.ROOT));
                assertThat(producer.send(new ProducerRecord<>(topic.name(), partition, "key-" + i, value)))
                        .succeedsWithin(Duration.ofSeconds(5));
            }
            producer.flush();

            var records = consumeN(tester, topic.name(), TOTAL);
            assertThat(records).hasSize(TOTAL);
            var actual = records.stream()
                    .collect(Collectors.groupingBy(
                            record -> record.partition(),
                            Collectors.mapping(record -> record.value(), Collectors.toList())));
            assertThat(actual).containsOnlyKeys(expected.keySet());
            expected.forEach((partition, values) -> assertThat(actual.get(partition))
                    .as("partition %d must deliver its records in produce order, transformed", partition)
                    .containsExactlyElementsOf(values));
        }
    }
}
