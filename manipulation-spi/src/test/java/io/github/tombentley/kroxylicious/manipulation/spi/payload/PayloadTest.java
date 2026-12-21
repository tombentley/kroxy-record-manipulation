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
 * Tests for {@link Payload}: the bytes/tree duality, memoized encode, the zero-marshalling check, and the
 * fallback re-encode.
 */
class PayloadTest {

    private static final byte[] HELLO = "hello".getBytes(StandardCharsets.UTF_8);

    private final ReverseStringCodec codec = ReverseStringCodec.jsonLike();
    private final PayloadContext context = PayloadContext.simple();

    @Test
    void ofBytesRejectsNull() {
        assertThatThrownBy(() -> Payload.ofBytes(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void ofBytesWithZeroRemainingYieldsTheEmptySingleton() {
        assertThat(Payload.ofBytes(ByteBuffer.allocate(0))).isSameAs(Payload.Empty.INSTANCE);
        assertThat(Payload.ofBytes(ByteBuffer.wrap(new byte[0]))).isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void ofBytesWithZeroRemainingAtTheCurrentPositionYieldsTheEmptySingleton() {
        ByteBuffer source = ByteBuffer.wrap("hello".getBytes(StandardCharsets.UTF_8));
        source.position(source.limit());
        assertThat(Payload.ofBytes(source)).isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void ofBytesNonEmptyYieldsAPresentPayload() {
        assertThat(Payload.ofBytes(ByteBuffer.wrap(HELLO))).isInstanceOf(Payload.Present.class);
    }

    @Test
    void presentRejectsAZeroRemainingBuffer() {
        assertThatThrownBy(() -> new Payload.Present(ByteBuffer.allocate(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullAndEmptyAreSingletons() {
        assertThat(Payload.Null.INSTANCE).isSameAs(Payload.Null.INSTANCE);
        assertThat(Payload.Empty.INSTANCE).isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void nullCarriesNoBytesAndNoTree() {
        assertThatThrownBy(Payload.Null.INSTANCE::bytes).isInstanceOf(IllegalStateException.class);
        ReverseStringCodec counting = ReverseStringCodec.jsonLike();
        assertThatThrownBy(() -> Payload.Null.INSTANCE.as(counting)).isInstanceOf(IllegalStateException.class);
        assertThat(counting.reads).isZero();
    }

    @Test
    void emptyHandsOutFreshZeroRemainingReadOnlyBuffers() {
        ByteBuffer first = Payload.Empty.INSTANCE.bytes();
        ByteBuffer second = Payload.Empty.INSTANCE.bytes();
        assertThat(first).isNotSameAs(second);
        assertThat(first.remaining()).isZero();
        assertThat(first.isReadOnly()).isTrue();
    }

    @Test
    void emptyIsParsedAsAZeroRemainingBuffer() {
        // a codec that accepts anything — even nothing — sees a zero-remaining buffer, not an exception
        assertThat(context.read(Payload.Empty.INSTANCE, codec)).isEqualTo("");
        assertThat(codec.reads).isEqualTo(1);
    }

    @Test
    void ofBytesExposesRemainingContentAsAReadOnlyView() {
        Payload payload = Payload.ofBytes(ByteBuffer.wrap(HELLO));
        ByteBuffer bytes = payload.bytes();
        assertThat(bytes.isReadOnly()).isTrue();
        assertThat(bytes.position()).isZero();
        assertThat(bytes.remaining()).isEqualTo(HELLO.length);
        byte[] actual = new byte[bytes.remaining()];
        bytes.get(actual);
        assertThat(actual).isEqualTo(HELLO);
    }

    @Test
    void ofBytesStartsFromTheBuffersCurrentPosition() {
        ByteBuffer source = ByteBuffer.wrap("xxhelloxx".getBytes(StandardCharsets.UTF_8));
        source.position(2);
        source.limit(7);
        Payload payload = Payload.ofBytes(source);
        byte[] actual = new byte[payload.bytes().remaining()];
        payload.bytes().get(actual);
        assertThat(new String(actual, StandardCharsets.UTF_8)).isEqualTo("hello");
    }

    @Test
    void bytesHandsOutIndependentViews() {
        Payload payload = Payload.ofBytes(ByteBuffer.wrap(HELLO));
        ByteBuffer first = payload.bytes();
        ByteBuffer second = payload.bytes();
        assertThat(first).isNotSameAs(second);
        first.position(HELLO.length);
        assertThat(second.position()).isZero();
    }

    @Test
    void treePayloadEncodesLazilyAndOnlyOnce() {
        Payload payload = context.write(codec, "hello");
        assertThat(codec.writes).isZero();
        ByteBuffer first = payload.bytes();
        assertThat(codec.writes).isEqualTo(1);
        ByteBuffer second = payload.bytes();
        assertThat(codec.writes).isEqualTo(1);
        assertThat(first).isNotSameAs(second);
        assertThat(second.remaining()).isEqualTo(first.remaining());
    }

    @Test
    void bytesOfATreePayloadCarriesTheEncodedForm() {
        Payload payload = context.write(codec, "hello");
        byte[] actual = new byte[payload.bytes().remaining()];
        payload.bytes().get(actual);
        assertThat(new String(actual, StandardCharsets.UTF_8)).isEqualTo("olleh");
    }

    @Test
    void asReusesATagCompatibleTreeWithoutReadingOrWriting() {
        Payload payload = context.write(codec, "hello");
        String tree = context.read(payload, codec);
        assertThat(tree).isSameAs("hello");
        assertThat(codec.reads).isZero();
        assertThat(codec.writes).isZero();
    }

    @Test
    void asReencodesWhenTheCodecsSchemaKeyDiffers() {
        ReverseStringCodec otherSchema = new ReverseStringCodec(7L);
        Payload payload = context.write(codec, "hello");
        String result = context.read(payload, otherSchema);
        assertThat(result).isEqualTo("hello");
        // one honest re-encode with the carrying codec, one parse with the new codec
        assertThat(codec.writes).isEqualTo(1);
        assertThat(otherSchema.reads).isEqualTo(1);
    }

    @Test
    void asReencodesWhenTheCodecClassDiffers() {
        // an anonymous subclass is a different codec class; the reuse check compares classes with ==
        ReverseStringCodec otherCodec = new ReverseStringCodec(null) {
        };
        Payload payload = context.write(codec, "hello");
        assertThat(context.read(payload, otherCodec)).isEqualTo("hello");
        assertThat(codec.writes).isEqualTo(1);
        assertThat(otherCodec.reads).isEqualTo(1);
    }

    @Test
    void asReencodesWhenTheTreeTypeDiffers() {
        // StringBuilderCodec reports the same tag class (ReverseStringCodec.class) but declares a different
        // tree type; the carried String tree must not be handed out as a StringBuilder.
        StringBuilderCodec codec2 = new StringBuilderCodec();
        Payload payload = context.write(codec, "hello");
        StringBuilder result = context.read(payload, codec2);
        assertThat(result.toString()).isEqualTo("hello");
        assertThat(codec.writes).isEqualTo(1); // re-encoded with the carrying codec...
        assertThat(codec2.reads).isEqualTo(1); // ...and parsed with the requested one
    }

    @Test
    void asParsesBytesBackedPayloads() {
        Payload payload = Payload.ofBytes(ByteBuffer.wrap("olleh".getBytes(StandardCharsets.UTF_8)));
        assertThat(context.read(payload, codec)).isEqualTo("hello");
        assertThat(codec.reads).isEqualTo(1);
    }

    @Test
    void codecReturningNullFromWriteFailsWithALegibleError() {
        ReverseStringCodec broken = new BrokenCodec();
        Payload payload = context.write(broken, "hello");
        assertThatThrownBy(payload::bytes).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("BrokenCodec");
    }

    /** A named subclass so the failure message can name the codec class legibly. Tests only. */
    private static final class BrokenCodec extends ReverseStringCodec {
        private BrokenCodec() {
            super(null);
        }

        @Override
        public ByteBuffer write(String tree) {
            return null;
        }
    }
}
