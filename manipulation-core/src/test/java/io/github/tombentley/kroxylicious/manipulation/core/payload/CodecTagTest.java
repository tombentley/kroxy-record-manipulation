/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link CodecTag}: construction validation and value semantics.
 */
class CodecTagTest {

    @Test
    void nullCodecIsRejected() {
        assertThatThrownBy(() -> new CodecTag(null, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullSchemaKeyIsAllowed() {
        assertThat(new CodecTag(ReverseStringCodec.class, null).schemaKey()).isNull();
    }

    @Test
    void sameValuesAreEqual() {
        assertThat(new CodecTag(ReverseStringCodec.class, null))
                .isEqualTo(new CodecTag(ReverseStringCodec.class, null));
        assertThat(new CodecTag(ReverseStringCodec.class, 123L))
                .isEqualTo(new CodecTag(ReverseStringCodec.class, 123L));
        assertThat(new CodecTag(ReverseStringCodec.class, "fingerprint"))
                .isEqualTo(new CodecTag(ReverseStringCodec.class, "fingerprint"));
    }

    @Test
    void differentCodecClassesAreNotEqual() {
        assertThat(new CodecTag(ReverseStringCodec.class, null))
                .isNotEqualTo(new CodecTag(StringBuilderCodec.class, null));
    }

    @Test
    void differentSchemaKeysAreNotEqual() {
        assertThat(new CodecTag(ReverseStringCodec.class, 1L)).isNotEqualTo(new CodecTag(ReverseStringCodec.class, 2L));
        assertThat(new CodecTag(ReverseStringCodec.class, "a")).isNotEqualTo(new CodecTag(ReverseStringCodec.class, "b"));
    }

    @Test
    void nullSchemaKeyIsNotEqualToAPresentOne() {
        assertThat(new CodecTag(ReverseStringCodec.class, null))
                .isNotEqualTo(new CodecTag(ReverseStringCodec.class, "fingerprint"));
    }

    @Test
    void hashCodeIsConsistentWithEquals() {
        assertThat(new CodecTag(ReverseStringCodec.class, 123L))
                .hasSameHashCodeAs(new CodecTag(ReverseStringCodec.class, 123L));
    }

    @Test
    void toStringShowsSimpleClassNameAndSchemaKey() {
        assertThat(new CodecTag(ReverseStringCodec.class, 123L).toString())
                .contains("ReverseStringCodec")
                .contains("123");
        assertThat(new CodecTag(ReverseStringCodec.class, null).toString())
                .contains("ReverseStringCodec")
                .contains("null");
    }
}
