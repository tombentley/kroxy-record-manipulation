/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordEditTest {

    @Test
    void keepIsKeep() {
        RecordEdit edit = RecordEdit.keep();

        assertThat(edit.isKeep()).isTrue();
        assertThat(edit.isDrop()).isFalse();
        assertThat(edit.editsKey()).isFalse();
        assertThat(edit.editsValue()).isFalse();
        assertThat(edit.editsHeaders()).isFalse();
    }

    @Test
    void dropIsDropNotKeep() {
        RecordEdit edit = RecordEdit.drop();

        assertThat(edit.isDrop()).isTrue();
        assertThat(edit.isKeep()).isFalse();
        assertThat(edit.editsKey()).isFalse();
        assertThat(edit.editsValue()).isFalse();
        assertThat(edit.editsHeaders()).isFalse();
    }

    @Test
    void valueShorthandEditsValueOnly() {
        RecordEdit edit = RecordEdit.value(bb("new-value"));

        assertThat(edit.editsValue()).isTrue();
        assertThat(edit.editsKey()).isFalse();
        assertThat(edit.editsHeaders()).isFalse();
        assertThat(edit.isKeep()).isFalse();
    }

    @Test
    void builderWithNoEditsBuildsKeep() {
        assertThat(RecordEdit.builder().build().isKeep()).isTrue();
    }

    @Test
    void builderTracksEachMemberIndependently() {
        RecordEdit keyOnly = RecordEdit.builder().key(bb("k")).build();
        assertThat(keyOnly.editsKey()).isTrue();
        assertThat(keyOnly.editsValue()).isFalse();
        assertThat(keyOnly.editsHeaders()).isFalse();

        RecordEdit valueOnly = RecordEdit.builder().clearValue().build();
        assertThat(valueOnly.editsValue()).isTrue();
        assertThat(valueOnly.editsKey()).isFalse();

        RecordEdit headersOnly = RecordEdit.builder().clearHeaders().build();
        assertThat(headersOnly.editsHeaders()).isTrue();
        assertThat(headersOnly.editsKey()).isFalse();
        assertThat(headersOnly.editsValue()).isFalse();
    }

    @Test
    void nullKeyAndValueAreRejectedByTheBuilder() {
        assertThatThrownBy(() -> RecordEdit.builder().key(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("clearKey");
        assertThatThrownBy(() -> RecordEdit.builder().value(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("clearValue");
    }

    @Test
    void setHeadersReplacesWholesale() {
        RecordEdit edit = RecordEdit.builder().setHeaders(List.of(header("x", "9"))).build();

        assertThat(edit.editsHeaders()).isTrue();

        StubRecordView record = new StubRecordView(List.of(header("a", "1")));
        List<HeaderView> resolved = edit.members().resolveHeaders(record);
        assertThat(resolved).extracting(HeaderView::name).containsExactly("x");
    }

    @Test
    void clearHeadersRemovesAllHeaders() {
        RecordEdit edit = RecordEdit.builder().clearHeaders().build();

        StubRecordView record = new StubRecordView(List.of(header("a", "1"), header("b", "2")));
        assertThat(edit.members().resolveHeaders(record)).isEmpty();
    }

    @Test
    void headersConsumerConfiguresHeaderEditsInline() {
        RecordEdit edit = RecordEdit.builder()
                .headers(h -> h.addLast("c", bytes("9")))
                .build();

        StubRecordView record = new StubRecordView(List.of(header("a", "1")));
        assertThat(edit.members().resolveHeaders(record))
                .extracting(HeaderView::name)
                .containsExactly("a", "c");
    }

    @Test
    void resolveFallsBackToOriginalMembersWhenNotEdited() {
        RecordEdit edit = RecordEdit.keep();
        StubRecordView record = new StubRecordView(List.of(header("a", "1")));

        assertThat(edit.members().resolveKey(record)).isSameAs(record.key());
        assertThat(edit.members().resolveValue(record)).isSameAs(record.value());
        assertThat(edit.members().resolveHeaders(record)).isSameAs(record.headers());
    }

    @Test
    void resolveReturnsEditedMembersWhenEdited() {
        ByteBuffer k = bb("new-key");
        ByteBuffer v = bb("new-value");
        RecordEdit edit = RecordEdit.builder().key(k).value(v).build();
        StubRecordView record = new StubRecordView(List.of());

        assertThat(edit.members().resolveKey(record)).isSameAs(k);
        assertThat(edit.members().resolveValue(record)).isSameAs(v);
    }

    @Test
    void clearedKeyAndValueResolveToNull() {
        RecordEdit edit = RecordEdit.builder().clearKey().clearValue().build();
        StubRecordView record = new StubRecordView(List.of());

        assertThat(edit.members().resolveKey(record)).isNull();
        assertThat(edit.members().resolveValue(record)).isNull();
    }

    // --- helpers ---

    private static HeaderView header(String key, String value) {
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(bytes(value)).asReadOnlyBuffer());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static ByteBuffer bb(String s) {
        return ByteBuffer.wrap(bytes(s));
    }

    /**
     * A minimal {@link RecordView} for testing edit resolution without encoding a batch.
     */
    private static final class StubRecordView implements RecordView {

        private final ByteBuffer key = ByteBuffer.wrap(bytes("orig-key"));
        private final ByteBuffer value = ByteBuffer.wrap(bytes("orig-value"));
        private final List<HeaderView> headers;

        private StubRecordView(List<HeaderView> headers) {
            this.headers = headers;
        }

        @Override
        public long offset() {
            return 0;
        }

        @Override
        public long timestamp() {
            return 0;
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
            return key;
        }

        @Override
        public boolean hasValue() {
            return true;
        }

        @Override
        public ByteBuffer value() {
            return value;
        }

        @Override
        public List<HeaderView> headers() {
            return headers;
        }

        @Override
        public int sizeInBytes() {
            return 0;
        }
    }
}
