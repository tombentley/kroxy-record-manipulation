/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link CodecTag}: construction validation and value semantics.
 */
class CodecTagTest {

    @Test
    void nullCodecIdIsRejected() {
        assertThatThrownBy(() -> new CodecTag(null, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void blankCodecIdIsRejected() {
        assertThatThrownBy(() -> new CodecTag("", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CodecTag("   ", null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullSchemaKeyIsAllowed() {
        assertThat(new CodecTag("json", null).schemaKey()).isNull();
    }

    @Test
    void sameValuesAreEqual() {
        assertThat(new CodecTag("json", null)).isEqualTo(new CodecTag("json", null));
        assertThat(new CodecTag("avro", 123L)).isEqualTo(new CodecTag("avro", 123L));
        assertThat(new CodecTag("avro", "fingerprint")).isEqualTo(new CodecTag("avro", "fingerprint"));
    }

    @Test
    void differentCodecIdsAreNotEqual() {
        assertThat(new CodecTag("avro", null)).isNotEqualTo(new CodecTag("protobuf", null));
    }

    @Test
    void differentSchemaKeysAreNotEqual() {
        assertThat(new CodecTag("avro", 1L)).isNotEqualTo(new CodecTag("avro", 2L));
        assertThat(new CodecTag("avro", "a")).isNotEqualTo(new CodecTag("avro", "b"));
    }

    @Test
    void nullSchemaKeyIsNotEqualToAPresentOne() {
        assertThat(new CodecTag("avro", null)).isNotEqualTo(new CodecTag("avro", "fingerprint"));
    }

    @Test
    void hashCodeIsConsistentWithEquals() {
        assertThat(new CodecTag("avro", 123L)).hasSameHashCodeAs(new CodecTag("avro", 123L));
    }
}
