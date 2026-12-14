/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link PayloadContext#simple()} contract: read reuses trees like
 * {@link Payload#as(PayloadCodec)} and write creates lazily-encoded tree payloads.
 */
class PayloadContextTest {

    private final ReverseStringCodec codec = ReverseStringCodec.jsonLike();
    private final PayloadContext context = PayloadContext.simple();

    @Test
    void writeCreatesATreeBackedPayloadThatEncodesLazily() {
        Payload payload = context.write(codec, "hello");
        assertThat(codec.writes).isZero();
        payload.bytes();
        assertThat(codec.writes).isEqualTo(1);
    }

    @Test
    void readReusesACarriedTree() {
        Payload payload = context.write(codec, "hello");
        assertThat(context.read(payload, codec)).isSameAs("hello");
        assertThat(codec.reads).isZero();
    }

    @Test
    void readParsesBytesBackedPayloads() {
        Payload payload = Payload.ofBytes(ByteBuffer.wrap("olleh".getBytes(StandardCharsets.UTF_8)));
        assertThat(context.read(payload, codec)).isEqualTo("hello");
    }

    @Test
    void writeRejectsNullArguments() {
        assertThatThrownBy(() -> context.write(null, "hello")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> context.write(codec, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void readRejectsNullArguments() {
        Payload payload = context.write(codec, "hello");
        assertThatThrownBy(() -> context.read(null, codec)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> context.read(payload, null)).isInstanceOf(NullPointerException.class);
    }
}
