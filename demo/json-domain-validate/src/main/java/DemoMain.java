/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;

import io.kroxylicious.proxy.config.NamedFilterDefinition;

import io.kroxylicious.testing.integration.config.NamedFilterDefinitionBuilder;
import io.kroxylicious.testing.integration.tester.KroxyliciousTester;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.common.KafkaClusterConfig;
import io.kroxylicious.testing.kafka.common.KafkaClusterExecutionMode;
import io.kroxylicious.testing.kafka.invm.InVMKafkaCluster;

import io.github.tombentley.kroxylicious.manipulation.filter.RecordManipulation;

import static io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils.proxy;
import static io.kroxylicious.testing.integration.tester.KroxyliciousTesters.kroxyliciousTester;

/**
 * Fires up a real (in-VM, KRaft) Kafka cluster, a real Kroxylicious proxy carrying the manipulation filter with
 * one step — {@code ApplyTo(recordValue)} nesting {@code JsonDomainValidate} — and a producer that pushes six
 * order records through the proxy. Three records break the configured business rules (a malformed GB postcode, a
 * missing postcode, too many phone numbers) and are rejected with {@code INVALID_RECORD} by the proxy; the rest
 * pass through and land in the topic, including the tombstone.
 *
 * <p>Then it consumes the topic through the proxy and prints what actually landed. The exit code is {@code 0}
 * when the broker's contents match the expectation, {@code 1} otherwise.
 *
 * <p>No registry, no containers, no network: the demo uses the <em>unframed</em> mode of the plugin (no
 * {@code service} configured), which is the self-contained case.
 */
public class DemoMain {

    private static final String TOPIC = "orders";

    public static void main(String[] args) throws Exception {
        KafkaClusterConfig clusterConfig = KafkaClusterConfig.builder()
                .execMode(KafkaClusterExecutionMode.IN_VM)
                .kraftMode(true)
                .brokersNum(1)
                .build();

        System.out.println("demo/json-domain-validate -- real Kafka (in-VM KRaft), real proxy, real validation");
        System.out.println();

        try (KafkaCluster cluster = new InVMKafkaCluster(clusterConfig)) {
            cluster.start();
            System.out.println("kafka: in-VM KRaft cluster up at " + cluster.getBootstrapServers());

            try (var admin = org.apache.kafka.clients.admin.Admin.create(cluster.getKafkaClientConfiguration())) {
                admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(TOPIC, 1, (short) 1)))
                        .all()
                        .get(30, java.util.concurrent.TimeUnit.SECONDS);
            }
            System.out.println("kafka: topic '" + TOPIC + "' created (1 partition)");

            NamedFilterDefinition filter = manipulationFilter(filterConfig(TOPIC));
            var config = proxy(cluster)
                    .addToFilterDefinitions(filter)
                    .addToDefaultFilters(filter.name());

            try (KroxyliciousTester tester = kroxyliciousTester(config)) {
                System.out.println("proxy: listening; filter 'manipulation' = ApplyTo(recordValue) -> JsonDomainValidate");
                System.out.println("        validations: gb-postcode (minMatches 1), phones (maxMatches 2)");
                System.out.println();

                produceOrders(tester);

                System.out.println();
                consumeOrders(tester);
            }
        }
    }

    private static void produceOrders(KroxyliciousTester tester) throws Exception {
        Map<String, Object> producerOverrides = Map.of(
                ProducerConfig.RETRIES_CONFIG, 0,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000,
                ProducerConfig.LINGER_MS_CONFIG, 0);

        record Order(String id, String json) {
        }

        List<Order> orders = List.of(
                new Order("A-1001", "{\"orderId\":\"A-1001\",\"address\":{\"postcode\":\"SW1A 1AA\"},\"amount\":129.5,\"phones\":[\"+441632960000\"]}"),
                new Order("A-1002", "{\"orderId\":\"A-1002\",\"address\":{\"postcode\":\"NOT A POSTCODE\"},\"amount\":80}"),
                new Order("A-1003", "{\"orderId\":\"A-1003\",\"amount\":42}"),
                new Order("A-1004", "{\"orderId\":\"A-1004\",\"address\":{\"postcode\":\"M1 1AA\"},\"phones\":[\"+441632960000\",\"+441632960001\",\"+441632960002\"]}"));

        try (var producer = tester.producer(producerOverrides)) {
            for (Order order : orders) {
                outcome(producer.send(new ProducerRecord<>(TOPIC, order.id(), order.json())), order.id());
            }
            outcome(producer.send(new ProducerRecord<>(TOPIC, "A-1005", null)), "A-1005 (tombstone)");
        }
        System.out.println();
    }

    private static void outcome(java.util.concurrent.Future<?> future, String label) throws Exception {
        try {
            future.get();
            System.out.printf("  produce %-22s -> ACCEPTED%n", label);
        }
        catch (ExecutionException e) {
            if (e.getCause() instanceof InvalidRecordException) {
                System.out.printf("  produce %-22s -> REJECTED (INVALID_RECORD)%n", label);
            }
            else {
                throw e;
            }
        }
    }

    private static void consumeOrders(KroxyliciousTester tester) throws Exception {
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_ID_CONFIG, "demo-json-domain-validate");
        boolean landed1001 = false;
        boolean tombstone = false;
        int count = 0;
        try (var consumer = tester.consumer(consumerConfig)) {
            consumer.subscribe(Set.of(TOPIC));
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
            count = records.count();
            System.out.println("consumed " + count + " record(s) from the broker:");
            for (ConsumerRecord<String, String> record : records) {
                if (record.value() == null) {
                    System.out.printf("  key=%s value=(tombstone)%n", record.key());
                    tombstone = true;
                }
                else {
                    System.out.printf("  key=%s value=%s%n", record.key(), record.value());
                    landed1001 = record.value().contains("A-1001");
                }
            }
        }

        boolean ok = landed1001 && tombstone && count == 2;
        System.out.println();
        System.out.println(ok
                ? "OK: exactly the valid order and the tombstone landed; the three rule-breaking orders were rejected."
                : "MISMATCH: the broker's contents do not match the expectation — see above.");
        if (!ok) {
            System.exit(1);
        }
    }

    private static NamedFilterDefinition manipulationFilter(Map<String, Object> filterConfig) {
        return new NamedFilterDefinitionBuilder("manipulation", RecordManipulation.class.getName())
                .withConfig(filterConfig)
                .build();
    }

    private static Map<String, Object> intoCluster(String topic) {
        return Map.of("direction", "INTO_CLUSTER", "inTopic", Map.of("withName", topic));
    }

    private static Map<String, Object> filterConfig(String topic) {
        List<Map<String, Object>> validations = List.of(
                Map.of("path", "$.address.postcode",
                        "code", "gb-postcode",
                        "minMatches", 1,
                        "checks", List.of(Map.of(
                                "kind", "string",
                                "check", "value.matches('^[A-Za-z]{1,2}[0-9][0-9A-Za-z]? ?[0-9][A-Za-z]{2}$')",
                                "message", "postcode is not a GB format"))),
                Map.of("path", "$.phones[*]",
                        "code", "phones-max",
                        "minMatches", 0,
                        "maxMatches", 2,
                        "checks", List.of(Map.of(
                                "kind", "string",
                                "check", "value.matches('^[+]?[0-9]{10,15}$')",
                                "message", "phone must be 10-15 digits, optionally led by a +"))));

        Map<String, Object> applyTo = Map.of(
                "recordMember", "recordValue",
                "via", Map.of(
                        "plugin", "JsonDomainValidate",
                        "config", Map.of("validations", validations)));

        return Map.of(
                "onError", Map.of("policy", "respond"),
                "manipulations", List.of(Map.of(
                        "when", intoCluster(topic),
                        "then", Map.of("steps", List.of(Map.of(
                                "plugin", "ApplyTo",
                                "config", applyTo))))));
    }
}
