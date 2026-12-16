/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the per-step stage input: resolved-view memoization and the failure/drop cases of
 * {@code resolved()}. Uses hand-built views; the engine integration is covered by {@code RecordFoldTest}.
 */
class StageInputImplTest {

    private static final String TOPIC = "test-topic";
    private static final int PARTITION = 3;
    private static final Subject SUBJECT = Subject.anonymous();

    private static RecordView fakeRecord() {
        return new RecordView() {
            @Override
            public long offset() {
                return 7L;
            }

            @Override
            public long timestamp() {
                return 100L;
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
                return List.of();
            }

            @Override
            public int sizeInBytes() {
                return 1;
            }
        };
    }

    @Test
    void exposesTheTopicPartitionAndSubject() {
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), new StepEdit(RecordEdit.keep()), TOPIC, PARTITION, SUBJECT);

        assertThat(input.topic()).isEqualTo(TOPIC);
        assertThat(input.partition()).isEqualTo(PARTITION);
        assertThat(input.subject()).isSameAs(SUBJECT);
    }

    @Test
    void resolvedMemoizesTheResolvedViewForTheStep() {
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), new StepEdit(RecordEdit.keep()), TOPIC, PARTITION, SUBJECT);

        assertThat(input.resolved()).isSameAs(input.resolved());
    }

    @Test
    void resolvedSeesEditsFromEarlierSteps() {
        ByteBuffer replacement = ByteBuffer.wrap("masked".getBytes(StandardCharsets.UTF_8));
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), new StepEdit(RecordEdit.value(replacement)), TOPIC, PARTITION, SUBJECT);

        ByteBuffer value = input.resolved().value();
        byte[] out = new byte[value.remaining()];
        value.get(out);
        assertThat(new String(out, StandardCharsets.UTF_8)).isEqualTo("masked");
    }

    @Test
    void resolvedThrowsWhenThePendingOutcomeIsAFailure() {
        StepFailure failure = new StepFailure(new PermanentTransformException("boom"), 2, "some-plugin");
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), failure, TOPIC, PARTITION, SUBJECT);

        assertThatThrownBy(input::resolved)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("2")
                .hasMessageContaining("some-plugin");
    }

    @Test
    void resolvedThrowsWhenThePendingEditDropsTheRecord() {
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), new StepEdit(RecordEdit.drop()), TOPIC, PARTITION, SUBJECT);

        assertThatThrownBy(input::resolved)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("drop");
    }

    @Test
    void batchIsTheViewPassedAtConstruction() {
        BatchView batch = null;
        StageInputImpl input = new StageInputImpl(batch, fakeRecord(), new StepEdit(RecordEdit.keep()), TOPIC, PARTITION, SUBJECT);

        assertThat(input.batch()).isSameAs(batch);
    }

    @Test
    void exposesTheWireRecordMetadata() {
        StageInputImpl input = new StageInputImpl(null, fakeRecord(), new StepEdit(RecordEdit.keep()), TOPIC, PARTITION, SUBJECT);

        assertThat(input.offset()).isEqualTo(7L);
        assertThat(input.timestamp()).isEqualTo(100L);
        assertThat(input.sequence()).isEqualTo(-1);
        assertThat(input.sizeInBytes()).isEqualTo(1);
    }
}
