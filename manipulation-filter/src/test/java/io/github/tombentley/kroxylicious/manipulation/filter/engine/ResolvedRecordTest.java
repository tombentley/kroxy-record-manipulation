/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contract tests for {@link ResolvedRecord}: key and value are read-only views sharing content with the slices
 * the edit produced, headers are never null, and the views are always usable for reading.
 */
class ResolvedRecordTest {

    @Test
    void resolvedBuffersAreReadOnlyViewsSharingContentWithTheEdit() {
        // Given an edit whose buffer the resolved record must view, not copy
        ByteBuffer editBuffer = ByteBuffer.wrap("masked".getBytes(StandardCharsets.UTF_8));

        // When
        ResolvedRecord resolved = RecordEdit.value(editBuffer).resolve(originalView());

        // Then
        assertThat(resolved.value().isReadOnly()).isTrue();
        assertThat(resolved.key().isReadOnly()).isTrue();
        assertThat(StandardCharsets.UTF_8.decode(resolved.value().duplicate()).toString()).isEqualTo("masked");
        // shared content: the view is not a detached snapshot
        editBuffer.put(0, (byte) 'M');
        assertThat(resolved.value().get(0)).isEqualTo((byte) 'M');
    }

    @Test
    void keepEditResolvesToReadOnlyViewsOfTheOriginal() {
        ResolvedRecord resolved = RecordEdit.keep().resolve(originalView());
        assertThat(resolved.key().isReadOnly()).isTrue();
        assertThat(resolved.value().isReadOnly()).isTrue();
        assertThat(StandardCharsets.UTF_8.decode(resolved.key().duplicate()).toString()).isEqualTo("k");
    }

    @Test
    void contentModifyingCallsThrowReadOnlyBufferException() {
        ResolvedRecord resolved = RecordEdit.keep().resolve(originalView());
        assertThatThrownBy(() -> resolved.value().put((byte) 0))
                .isInstanceOf(java.nio.ReadOnlyBufferException.class);
        assertThatThrownBy(() -> resolved.value().compact())
                .isInstanceOf(java.nio.ReadOnlyBufferException.class);
        assertThatThrownBy(() -> resolved.key().put((byte) 0))
                .isInstanceOf(java.nio.ReadOnlyBufferException.class);
        // index operations do NOT throw — they only affect this view, never the shared content
        resolved.value().flip();
        assertThat(resolved.value().position()).isZero();
    }

    @Test
    void viewPositionAndLimitAreIndependentOfTheSource() {
        RecordView view = originalView();
        ResolvedRecord resolved = RecordEdit.keep().resolve(view);
        resolved.value().position(1);
        assertThat(view.value().position()).isZero();
    }

    @Test
    void nullKeyAndValueSurviveResolution() {
        ResolvedRecord resolved = RecordEdit.builder().clearKey().clearValue().build().resolve(originalView());
        assertThat(resolved.key()).isNull();
        assertThat(resolved.value()).isNull();
        assertThat(resolved.hasKey()).isFalse();
        assertThat(resolved.hasValue()).isFalse();
    }

    @Test
    void nullHeadersAreRejectedAtConstruction() {
        assertThatThrownBy(() -> new ResolvedRecord(null, null, null, 0L))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("headers");
    }

    @Test
    void emptyHeadersAreAccepted() {
        ResolvedRecord resolved = RecordEdit.builder().clearHeaders().build().resolve(originalView());
        assertThat(resolved.headers()).isEmpty();
    }

    // --- helpers ---

    private static RecordView originalView() {
        MemoryRecords input = MemoryRecords.withRecords(5L, Compression.NONE,
                new SimpleRecord(1000L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8),
                        new Header[]{ new RecordHeader("h", "x".getBytes(StandardCharsets.UTF_8)) }));
        return views(input).get(0);
    }

    private static List<RecordView> views(MemoryRecords input) {
        List<RecordView> views = new ArrayList<>();
        for (BatchView batch : RecordFrames.of(input).batches()) {
            for (RecordView view : batch.records()) {
                views.add(view);
            }
        }
        return views;
    }
}
