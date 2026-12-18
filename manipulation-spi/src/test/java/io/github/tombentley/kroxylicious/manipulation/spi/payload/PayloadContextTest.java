/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;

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
    void recordContextAccessorsAreAbsentOutOfBand() {
        assertThat(context.topic()).isNull();
        assertThat(context.partition()).isNull();
        assertThat(context.subject()).isNull();
        assertThat(context.headers()).isEmpty();
    }

    @Test
    void aContextMaySupplyRecordContextWithoutChangingReadWrite() {
        PayloadContext withContext = new PayloadContext() {
            @Override
            public <T> T read(Payload payload, PayloadCodec<T> codec) {
                return payload.as(codec);
            }

            @Override
            public <T> Payload write(PayloadCodec<T> codec, T tree) {
                return Payload.Present.tree(codec, tree);
            }

            @Override
            public String topic() {
                return "orders";
            }

            @Override
            public Integer partition() {
                return 7;
            }

            @Override
            public io.kroxylicious.identity.Subject subject() {
                return io.kroxylicious.identity.Subject.anonymous();
            }

            @Override
            public java.util.List<HeaderView> headers() {
                return java.util.List.of(new HeaderView("wire", ByteBuffer.wrap("orig".getBytes(StandardCharsets.UTF_8))));
            }
        };

        assertThat(withContext.topic()).isEqualTo("orders");
        assertThat(withContext.partition()).isEqualTo(7);
        assertThat(withContext.subject().isAnonymous()).isTrue();
        assertThat(withContext.headers()).extracting(HeaderView::name).containsExactly("wire");
        Payload payload = withContext.write(codec, "hello");
        assertThat(withContext.read(payload, codec)).isSameAs("hello");
    }

    @Test
    void readRejectsNullArguments() {
        Payload payload = context.write(codec, "hello");
        assertThatThrownBy(() -> context.read(null, codec)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> context.read(payload, null)).isInstanceOf(NullPointerException.class);
    }
}
