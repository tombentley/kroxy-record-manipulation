/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sanity tests for the scripted payload-scope and record-scope test plugins.
 */
class TestPluginsTest {

    private static Payload payload(String text) {
        return Payload.ofBytes(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static String read(Payload payload) {
        ByteBuffer bytes = payload.bytes();
        byte[] out = new byte[bytes.remaining()];
        bytes.get(out);
        return new String(out, StandardCharsets.UTF_8);
    }

    @Test
    void upperCaseUppercasesAsciiAndLeavesOtherBytesAlone() {
        var transform = new UpperCasePayload().configure(new UpperCasePayload.Config(), null);

        Payload out = transform.apply(payload("aBcZ-09\u00e9"), PayloadContext.simple()).toCompletableFuture().join();

        assertThat(read(out)).isEqualTo("ABCZ-09\u00e9");
    }

    @Test
    void echoReturnsTheIdenticalPayload() {
        var transform = new EchoPayload().configure(new EchoPayload.Config(), null);

        Payload in = payload("abc");
        Payload out = transform.apply(in, PayloadContext.simple()).toCompletableFuture().join();

        assertThat(out).isSameAs(in);
    }

    @Test
    void failingPayloadThrowsWithTheConfiguredMessage() {
        var transform = new FailingPayload().configure(new FailingPayload.Config("not json"), null);

        assertThatThrownBy(() -> transform.apply(payload("x"), PayloadContext.simple()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("not json");
    }

    @Test
    void scriptedFailureRejectsUnknownCategoryAtConfigureTime() {
        assertThatThrownBy(() -> new ScriptedFailurePlugin()
                .configure(new ScriptedFailurePlugin.Config("boom", "sideways", null), null))
                .isInstanceOf(io.kroxylicious.proxy.plugin.PluginConfigurationException.class)
                .hasMessageContaining("category");
    }

    @Test
    void scriptedFailureCarriesTheTemporaryKindOnTheException() {
        var temporary = new ScriptedFailurePlugin()
                .configure(new ScriptedFailurePlugin.Config("boom", "temporary", null), null);

        assertThatThrownBy(() -> temporary.transform(new FakeStageInput(new StepEdit(RecordEdit.keep()))))
                .isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void scriptedFailurePassesAnIncomingFailureThroughUnchanged() {
        var failure = new StepFailure(new PermanentTransformException("origin"), 3, "OtherPlugin");
        var plugin = new ScriptedFailurePlugin()
                .configure(new ScriptedFailurePlugin.Config("boom", null, null), null);

        var out = plugin.transform(new FakeStageInput(failure)).toCompletableFuture().join();

        assertThat(out).isSameAs(failure);
    }

    @Test
    void latencyPluginHoldsTheStageUntilReleased() {
        var plugin = new LatencyPlugin()
                .configure(new LatencyPlugin.Config("test-gate"), null);
        StageInput input = new FakeStageInput(new StepEdit(RecordEdit.keep()));

        var stage = plugin.transform(input);

        assertThat(stage.toCompletableFuture().isDone()).isFalse();
        assertThat(LatencyPlugin.isArmed("test-gate")).isTrue();
        assertThat(LatencyPlugin.release("test-gate")).isTrue();
        assertThat(stage.toCompletableFuture().join()).isInstanceOf(StepEdit.class);
        assertThat(LatencyPlugin.release("test-gate")).isFalse();
    }

    /**
     * A minimal {@link StageInput} for tests that never touches the views: {@code batch()}, {@code offset()},
     * {@code timestamp()}, {@code sequence()}, {@code sizeInBytes()} and {@code resolved()} throw unsupported.
     */
    private record FakeStageInput(StepOutcome pending) implements StageInput {

        @Override
        public String topic() {
            return "test-topic";
        }

        @Override
        public int partition() {
            return 0;
        }

        @Override
        public Subject subject() {
            return Subject.anonymous();
        }

        @Override
        public BatchView batch() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long offset() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long timestamp() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int sequence() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int sizeInBytes() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ResolvedRecord resolved() {
            throw new UnsupportedOperationException();
        }
    }
}
