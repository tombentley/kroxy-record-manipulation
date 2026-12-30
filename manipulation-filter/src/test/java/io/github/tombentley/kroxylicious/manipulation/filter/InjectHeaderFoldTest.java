/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Records;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.BatchTransform;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordFrames;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.TransformOptions;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.InjectHeader;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.InjectHeaderConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The shipped InjectHeader plugin composed with a value edit in one per-record fold, driven through the
 * records engine exactly as the filter drives it: header injection riding the header fold alongside record-
 * axis stages, in configured order.
 */
class InjectHeaderFoldTest {

    private static final String TOPIC = "test-topic";
    private static final int PARTITION = 0;
    private static final Subject SUBJECT = Subject.anonymous();

    private static final Direction INTO_CLUSTER = Direction.INTO_CLUSTER;
    private static final ErrorPolicy FAIL = new ErrorPolicy(ErrorPolicy.Policy.FAIL);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    private Counter recordsMeter() {
        return Counter.builder("test.fold.records").register(registry);
    }

    private static MemoryRecords oneRecordBatch(Header[] headers) {
        return MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8), headers));
    }

    private MemoryRecords run(List<ConfiguredStep> steps, MemoryRecords input) {
        TransformOptions options = TransformOptions.builder()
                .executor(Runnable::run)
                .windowSize(50)
                .build();
        ByteBufferOutputStream out = new ByteBufferOutputStream(256);
        return RecordFrames.of(input)
                .applyAsync(BatchTransform.keep(),
                        RecordFold.create(List.of(new RecordFold.Block(steps)), INTO_CLUSTER, Runnable::run, recordsMeter(), FAIL, (failure, policy) -> {
                        }, TOPIC, PARTITION, SUBJECT), out, options)
                .toCompletableFuture().join();
    }

    private static RecordTransform maskValue() {
        return input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.value(ByteBuffer.wrap("masked".getBytes(StandardCharsets.UTF_8)))));
    }

    private static RecordTransform injectHeaderStep(String key, String value, String replace, String whenAbsent) {
        InjectHeader plugin = new InjectHeader();
        return plugin.configure(new InjectHeaderConfig(key, value, replace, whenAbsent), null);
    }

    private static List<String> headerLines(MemoryRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false)
                .findFirst()
                .map(record -> List.of(record.headers()).stream()
                        .map(h -> h.key() + "=" + new String(h.value(), StandardCharsets.UTF_8))
                        .toList())
                .orElse(List.of());
    }

    private static String resolvedValue(MemoryRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false)
                .findFirst()
                .map(record -> {
                    ByteBuffer value = record.value();
                    if (value == null) {
                        return (String) null;
                    }
                    byte[] buf = new byte[value.remaining()];
                    value.get(buf);
                    return new String(buf, StandardCharsets.UTF_8);
                })
                .orElse(null);
    }

    @Test
    void valueStepAndInjectHeaderComposeInOneFold() {
        Header[] original = { new RecordHeader("existing", "1".getBytes(StandardCharsets.UTF_8)) };
        MemoryRecords out = run(
                List.of(new ConfiguredStep("mask", maskValue(), FAIL),
                        new ConfiguredStep("inject", injectHeaderStep("x-injected", "yes", null, null), FAIL)),
                oneRecordBatch(original));

        assertThat(resolvedValue(out)).isEqualTo("masked");
        assertThat(headerLines(out)).containsExactly("existing=1", "x-injected=yes");
    }

    @Test
    void injectHeaderRunsInConfiguredOrderAroundHeaderEditingStages() {
        // an earlier stage injects x-trace-id itself; InjectHeader with replace: none must keep that value
        RecordTransform earlierInject = input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.builder()
                .headers(h -> h.addLast("x-trace-id", "earlier".getBytes(StandardCharsets.UTF_8)))
                .build()));

        MemoryRecords outNonOverriding = run(
                List.of(new ConfiguredStep("earlier", earlierInject, FAIL),
                        new ConfiguredStep("inject", injectHeaderStep("x-trace-id", "injected", "none", "addLast"), FAIL)),
                oneRecordBatch(new Header[0]));
        assertThat(headerLines(outNonOverriding)).containsExactly("x-trace-id=earlier");

        MemoryRecords outOverriding = run(
                List.of(new ConfiguredStep("earlier", earlierInject, FAIL),
                        new ConfiguredStep("inject", injectHeaderStep("x-trace-id", "injected", "last", "addLast"), FAIL)),
                oneRecordBatch(new Header[0]));
        assertThat(headerLines(outOverriding)).containsExactly("x-trace-id=injected");
    }

    @Test
    void injectHeaderAppliesPerRecordAcrossTheBatch() {
        MemoryRecords input = MemoryRecords.withRecords(0L, Compression.NONE,
                new SimpleRecord(100L, "k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8)),
                new SimpleRecord(101L, "k2".getBytes(StandardCharsets.UTF_8), "v2".getBytes(StandardCharsets.UTF_8)));

        MemoryRecords out = run(List.of(new ConfiguredStep("inject", injectHeaderStep("x-injected", "yes", null, null), FAIL)), input);

        List<List<String>> headers = StreamSupport.stream(((Records) out).records().spliterator(), false)
                .map(record -> List.of(record.headers()).stream().map(Header::key).toList())
                .toList();
        assertThat(headers).containsExactly(List.of("x-injected"), List.of("x-injected"));
    }
}
