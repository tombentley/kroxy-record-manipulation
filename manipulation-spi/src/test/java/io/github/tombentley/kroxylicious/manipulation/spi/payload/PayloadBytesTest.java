/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link Payload.Bytes} case: the bytes-backed member, unframed and schemaless.
 */
class PayloadBytesTest {

    private static final byte[] HELLO = "hello".getBytes(StandardCharsets.UTF_8);

    private final ReverseStringCodec codec = ReverseStringCodec.jsonLike();

    @Test
    void rejectsAZeroRemainingBuffer() {
        assertThatThrownBy(() -> new Payload.Bytes(ByteBuffer.allocate(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsNull() {
        assertThatThrownBy(() -> new Payload.Bytes(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void exposesRemainingContentAsAReadOnlyViewAtPositionZero() {
        ByteBuffer source = ByteBuffer.wrap("xxhelloxx".getBytes(StandardCharsets.UTF_8));
        source.position(2);
        source.limit(7);
        Payload payload = new Payload.Bytes(source);
        ByteBuffer bytes = payload.bytes();
        assertThat(bytes.isReadOnly()).isTrue();
        assertThat(bytes.position()).isZero();
        byte[] actual = new byte[bytes.remaining()];
        bytes.get(actual);
        assertThat(new String(actual, StandardCharsets.UTF_8)).isEqualTo("hello");
    }

    @Test
    void bytesHandsOutIndependentViews() {
        Payload payload = new Payload.Bytes(ByteBuffer.wrap(HELLO));
        ByteBuffer first = payload.bytes();
        ByteBuffer second = payload.bytes();
        assertThat(first).isNotSameAs(second);
        first.position(HELLO.length);
        assertThat(second.position()).isZero();
    }

    @Test
    void asParsesWithTheGivenCodec() {
        Payload payload = new Payload.Bytes(ByteBuffer.wrap("olleh".getBytes(StandardCharsets.UTF_8)));
        assertThat(payload.as(codec)).isEqualTo("hello");
        assertThat(codec.reads).isEqualTo(1);
    }

    @Test
    void framedAndUnframedBytesAreTheBytes() {
        Payload payload = new Payload.Bytes(ByteBuffer.wrap(HELLO));
        assertThat(Copying.copy(payload.framedBytes())).isEqualTo(HELLO);
        assertThat(Copying.copy(payload.unframedBytes())).isEqualTo(HELLO);
    }

    @Test
    void carriesNoIdentityAndNoFraming() {
        Payload payload = new Payload.Bytes(ByteBuffer.wrap(HELLO));
        assertThat(payload.schemaId()).isNull();
        assertThat(payload.rawSchemaType()).isNull();
        assertThat(payload.resolvedSchema()).isNull();
        assertThat(payload.framing()).isNull();
    }

    @Test
    void toStringPrintsNoContent() {
        Payload payload = new Payload.Bytes(ByteBuffer.wrap(HELLO));
        assertThat(payload).hasToString("Payload.Bytes[size=5]");
        assertThat(payload.toString()).doesNotContain("hello");
    }
}
