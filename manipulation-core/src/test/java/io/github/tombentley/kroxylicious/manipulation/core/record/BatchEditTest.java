/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.record.internal.CompressionType;

import io.github.tombentley.kroxylicious.manipulation.core.internal.TimestampMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchEditTest {

    @Test
    void keepIsKeep() {
        BatchEdit edit = BatchEdit.keep();

        assertThat(edit.isKeep()).isTrue();
        assertThat(edit.editsCompression()).isFalse();
        assertThat(edit.editsTimestamps()).isFalse();
        assertThat(edit.compression()).isNull();
        assertThat(edit.timestampMode()).isEqualTo(TimestampMode.KEEP);
        assertThat(edit.transformTimestamp(1234L)).isEqualTo(1234L);
    }

    @Test
    void compressionOnlyEditsCompression() {
        BatchEdit edit = BatchEdit.builder().compression(CompressionType.ZSTD).build();

        assertThat(edit.isKeep()).isFalse();
        assertThat(edit.editsCompression()).isTrue();
        assertThat(edit.editsTimestamps()).isFalse();
        assertThat(edit.compression()).isEqualTo(CompressionType.ZSTD);
        assertThat(edit.transformTimestamp(1234L)).isEqualTo(1234L);
    }

    @Test
    void shiftTimestampsAddsDelta() {
        BatchEdit edit = BatchEdit.builder().shiftTimestamps(1000L).build();

        assertThat(edit.isKeep()).isFalse();
        assertThat(edit.editsCompression()).isFalse();
        assertThat(edit.editsTimestamps()).isTrue();
        assertThat(edit.timestampMode()).isEqualTo(TimestampMode.SHIFT);
        assertThat(edit.transformTimestamp(100L)).isEqualTo(1100L);
        assertThat(edit.transformTimestamp(100L)).isEqualTo(edit.transformTimestamp(100L));
    }

    @Test
    void shiftTimestampsAcceptsNegativeDelta() {
        BatchEdit edit = BatchEdit.builder().shiftTimestamps(-250L).build();

        assertThat(edit.transformTimestamp(100L)).isEqualTo(-150L);
    }

    @Test
    void setTimestampsReplacesTimestamp() {
        BatchEdit edit = BatchEdit.builder().setTimestamps(777L).build();

        assertThat(edit.editsTimestamps()).isTrue();
        assertThat(edit.transformTimestamp(100L)).isEqualTo(777L);
        assertThat(edit.transformTimestamp(999999L)).isEqualTo(777L);
    }

    @Test
    void lastOfShiftAndSetWins() {
        BatchEdit setThenShift = BatchEdit.builder().setTimestamps(777L).shiftTimestamps(1000L).build();
        assertThat(setThenShift.timestampMode()).isEqualTo(TimestampMode.SHIFT);
        assertThat(setThenShift.transformTimestamp(100L)).isEqualTo(1100L);

        BatchEdit shiftThenSet = BatchEdit.builder().shiftTimestamps(1000L).setTimestamps(777L).build();
        assertThat(shiftThenSet.timestampMode()).isEqualTo(TimestampMode.SET);
        assertThat(shiftThenSet.transformTimestamp(100L)).isEqualTo(777L);
    }

    @Test
    void compressionMustNotBeNull() {
        assertThatThrownBy(() -> BatchEdit.builder().compression(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void equalsAndHashCodeAreConsistent() {
        BatchEdit a = BatchEdit.builder().compression(CompressionType.ZSTD).shiftTimestamps(1000L).build();
        BatchEdit b = BatchEdit.builder().compression(CompressionType.ZSTD).shiftTimestamps(1000L).build();
        BatchEdit c = BatchEdit.builder().compression(CompressionType.SNAPPY).shiftTimestamps(1000L).build();
        BatchEdit d = BatchEdit.builder().setTimestamps(1000L).build();

        assertThat(a).isEqualTo(b).hasSameHashCodeAs(b);
        assertThat(a).isNotEqualTo(c);
        assertThat(a).isNotEqualTo(d);
        assertThat(a).isNotEqualTo(null);
        assertThat(BatchEdit.keep()).isEqualTo(BatchEdit.keep());
        assertThat(BatchEdit.keep()).isNotEqualTo(a);
    }

    @Test
    void toStringShowsConfiguration() {
        BatchEdit edit = BatchEdit.builder().compression(CompressionType.ZSTD).shiftTimestamps(1000L).build();

        assertThat(edit.toString())
                .contains("zstd")
                .contains("SHIFT")
                .contains("1000");
    }
}
