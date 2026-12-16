/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * InjectHeader: configuration validation, inject-when-absent, replace-first/last, the keep variants, and
 * composition with the edits of earlier steps in the pipeline (presence is tested against the pipeline result so
 * far, not the record as read from the wire).
 */
class InjectHeaderTest {

    private static final BatchView BATCH = new BatchView() {
        @Override
        public long baseOffset() {
            return 0;
        }

        @Override
        public long lastOffset() {
            return 0;
        }

        @Override
        public byte magic() {
            return 2;
        }

        @Override
        public long maxTimestamp() {
            return 0;
        }

        @Override
        public TimestampType timestampType() {
            return TimestampType.CREATE_TIME;
        }

        @Override
        public CompressionType compression() {
            return CompressionType.NONE;
        }

        @Override
        public long producerId() {
            return -1;
        }

        @Override
        public short producerEpoch() {
            return -1;
        }

        @Override
        public int baseSequence() {
            return -1;
        }

        @Override
        public int partitionLeaderEpoch() {
            return -1;
        }

        @Override
        public boolean isTransactional() {
            return false;
        }

        @Override
        public int batchOrdinal() {
            return 0;
        }

        @Override
        public boolean isControlBatch() {
            return false;
        }

        @Override
        public int numRecords() {
            return 1;
        }

        @Override
        public Iterable<RecordView> records() {
            return List.of(record(List.of()));
        }
    };

    private static RecordView record(List<HeaderView> headers) {
        return new RecordView() {
            @Override
            public long offset() {
                return 1L;
            }

            @Override
            public long timestamp() {
                return 42L;
            }

            @Override
            public int sequence() {
                return -1;
            }

            @Override
            public boolean hasKey() {
                return true;
            }

            @Override
            public ByteBuffer key() {
                return ByteBuffer.wrap("k".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
            }

            @Override
            public boolean hasValue() {
                return true;
            }

            @Override
            public ByteBuffer value() {
                return ByteBuffer.wrap("v".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
            }

            @Override
            public List<HeaderView> headers() {
                return headers;
            }

            @Override
            public int sizeInBytes() {
                return 16;
            }
        };
    }

    private static HeaderView header(String key, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(bytes).asReadOnlyBuffer());
    }

    private static StageInput input(StepOutcome pending, List<HeaderView> originalHeaders) {
        RecordView original = record(originalHeaders);
        return new StageInput() {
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
                return BATCH;
            }

            @Override
            public long offset() {
                return original.offset();
            }

            @Override
            public long timestamp() {
                return original.timestamp();
            }

            @Override
            public int sequence() {
                return original.sequence();
            }

            @Override
            public int sizeInBytes() {
                return original.sizeInBytes();
            }

            @Override
            public StepOutcome pending() {
                return pending;
            }

            @Override
            public ResolvedRecord resolved() {
                if (!(pending instanceof StepEdit edit)) {
                    throw new IllegalStateException("no resolved form for a failure");
                }
                return edit.edit().resolve(original);
            }
        };
    }

    private static StepEdit keepEdit() {
        return new StepEdit(RecordEdit.keep());
    }

    private static StepEdit stepEdit(RecordEdit edit) {
        return new StepEdit(edit);
    }

    private static RecordTransform configure(InjectHeader.Config config) {
        return new InjectHeader().configure(config, null);
    }

    private static InjectHeader.Config config(String key, String value, String replace, String whenAbsent) {
        return new InjectHeader.Config(key, value, replace, whenAbsent);
    }

    private static StepOutcome join(CompletionStage<StepOutcome> stage) {
        return stage.toCompletableFuture().join();
    }

    /**
     * Apply the plugin to the given pending outcome and resolve what the real pipeline would write: the plugin's
     * output edit composed after the pending edit, resolved over the original record.
     */
    private static ResolvedRecord fold(RecordTransform transform, StepOutcome pending, List<HeaderView> originalHeaders) {
        StepOutcome out = join(transform.transform(input(pending, originalHeaders)));
        if (!(out instanceof StepEdit outEdit) || !(pending instanceof StepEdit baseEdit)) {
            throw new AssertionError("expected an edit out of the plugin, got " + out);
        }
        return baseEdit.edit().andThen(outEdit.edit()).resolve(record(originalHeaders));
    }

    private static List<String> headerLines(ResolvedRecord resolved) {
        return resolved.headers().stream()
                .map(h -> h.name() + "=" + (h.value() == null ? "<null>" : headerBytes(h.value())))
                .toList();
    }

    private static String headerBytes(ByteBuffer value) {
        byte[] buf = new byte[value.remaining()];
        value.get(buf);
        return new String(buf, StandardCharsets.UTF_8);
    }

    private static String valueOf(ResolvedRecord resolved) {
        ByteBuffer value = resolved.value();
        byte[] buf = new byte[value.remaining()];
        value.get(buf);
        return new String(buf, StandardCharsets.UTF_8);
    }

    // --- configuration ---

    @Test
    void rejectsMissingKey() {
        assertThatThrownBy(() -> configure(config(null, "v", null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("key must be configured");
        assertThatThrownBy(() -> configure(config("", "v", null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("key must be configured");
    }

    @Test
    void rejectsMissingValue() {
        assertThatThrownBy(() -> configure(config("x-trace-id", null, null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("value must be configured");
    }

    @Test
    void rejectsUnknownReplaceAndWhenAbsent() {
        assertThatThrownBy(() -> configure(config("k", "v", "sometimes", null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("replace must be one of 'none', 'first', 'last'");
        assertThatThrownBy(() -> configure(config("k", "v", null, "maybe")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("whenAbsent must be one of 'noop', 'addFirst', 'addLast'");
    }

    @Test
    void defaultsToReplaceLastAndAddLast() {
        RecordTransform transform = configure(config("x-trace-id", "abc", null, null));

        // absent: appended at the end
        List<HeaderView> absent = List.of(header("a", "1"));
        assertThat(headerLines(fold(transform, keepEdit(), absent))).containsExactly("a=1", "x-trace-id=abc");

        // present: only the last occurrence is replaced
        List<HeaderView> present = List.of(header("x-trace-id", "old-1"), header("y", "2"), header("x-trace-id", "old-2"));
        assertThat(headerLines(fold(transform, keepEdit(), present))).containsExactly("x-trace-id=old-1", "y=2", "x-trace-id=abc");
    }

    @Test
    void parsesOptionsCaseInsensitively() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "FIRST", "ADDFIRST"));

        List<HeaderView> original = List.of(header("b", "2"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("x-trace-id=abc", "b=2");
    }

    // --- injection into a record without the header ---

    @Test
    void addFirstInsertsAtTheStart() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "none", "addFirst"));

        List<HeaderView> original = List.of(header("a", "1"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("x-trace-id=abc", "a=1");
    }

    @Test
    void addLastAppendsAtTheEnd() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "none", "addLast"));

        List<HeaderView> original = List.of(header("a", "1"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("a=1", "x-trace-id=abc");
    }

    @Test
    void noopWhenAbsentLeavesAMissingHeaderMissing() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "none", "noop"));

        List<HeaderView> original = List.of(header("a", "1"));
        StepOutcome out = join(transform.transform(input(keepEdit(), original)));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    // --- replacing an existing header ---

    @Test
    void replaceFirstReplacesOnlyTheFirstOccurrence() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "first", "addLast"));

        List<HeaderView> original = List.of(header("x-trace-id", "old-1"), header("y", "2"), header("x-trace-id", "old-2"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("x-trace-id=abc", "y=2", "x-trace-id=old-2");
    }

    @Test
    void replaceLastReplacesOnlyTheLastOccurrence() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "last", "addLast"));

        List<HeaderView> original = List.of(header("x-trace-id", "old-1"), header("y", "2"), header("x-trace-id", "old-2"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("x-trace-id=old-1", "y=2", "x-trace-id=abc");
    }

    @Test
    void replaceNoneKeepsExistingHeaderVerbatim() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "none", "addLast"));

        List<HeaderView> original = List.of(header("x-trace-id", "old"));
        StepOutcome out = join(transform.transform(input(keepEdit(), original)));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void whenAbsentIsIgnoredWhenTheHeaderExists() {
        // replace first, whenAbsent noop: with the header present the replace applies; the noop does not block it
        RecordTransform transform = configure(config("x-trace-id", "abc", "first", "noop"));

        List<HeaderView> original = List.of(header("x-trace-id", "old"));
        assertThat(headerLines(fold(transform, keepEdit(), original))).containsExactly("x-trace-id=abc");
    }

    // --- composition with the pending pipeline result ---

    @Test
    void presenceIsTestedAgainstEarlierStagesEdits() {
        // an earlier stage added the header; with replace: none the plugin must keep the earlier stage's value
        RecordTransform transform = configure(config("x-trace-id", "injected", "none", "addLast"));
        StepEdit earlier = stepEdit(RecordEdit.builder()
                .headers(h -> h.addLast("x-trace-id", "earlier".getBytes(StandardCharsets.UTF_8)))
                .build());

        assertThat(headerLines(fold(transform, earlier, List.of()))).containsExactly("x-trace-id=earlier");
    }

    @Test
    void earlierStageClearingTheHeaderMakesItAbsentForThisStep() {
        // the original record had the header, but an earlier stage cleared all headers: the plugin must add it
        RecordTransform transform = configure(config("x-trace-id", "injected", "none", "addLast"));
        StepEdit earlier = stepEdit(RecordEdit.builder().clearHeaders().build());
        List<HeaderView> original = List.of(header("x-trace-id", "original"));

        assertThat(headerLines(fold(transform, earlier, original))).containsExactly("x-trace-id=injected");
    }

    @Test
    void pendingValueEditDoesNotAffectHeaderInjection() {
        RecordTransform transform = configure(config("x-trace-id", "abc", "last", "addLast"));
        StepEdit valueEdit = stepEdit(RecordEdit.value(ByteBuffer.wrap("masked".getBytes(StandardCharsets.UTF_8))));

        ResolvedRecord resolved = fold(transform, valueEdit, List.of());

        assertThat(valueOf(resolved)).isEqualTo("masked");
        assertThat(headerLines(resolved)).containsExactly("x-trace-id=abc");
    }

    // --- failure pass-through ---

    @Test
    void aPendingFailurePassesThroughUnchanged() {
        RecordTransform transform = configure(config("x-trace-id", "abc", null, null));
        StepFailure failure = new StepFailure(new PermanentTransformException("boom"), 0, "earlier-step");

        StepOutcome out = join(transform.transform(input(failure, List.of())));

        assertThat(out).isSameAs(failure);
    }

    @Test
    void aPendingDropYieldsKeep() {
        // resolved() is unavailable for a drop; the plugin must not throw, it just keeps
        RecordTransform transform = configure(config("x-trace-id", "abc", null, null));

        StepOutcome out = join(transform.transform(input(stepEdit(RecordEdit.drop()), List.of())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }
}
