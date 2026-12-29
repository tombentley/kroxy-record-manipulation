/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Copies the remaining content of a read-only buffer to a byte array. */
class Copying {
    static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }
}

/**
 * Tests for the framing surface: {@link Payload#schemaId()} (and its deprecated predecessor
 * {@link Payload#schemaKey()}), {@link Payload#framing()},
 * {@link Payload#framedBytes()}, {@link Payload#unframedBytes()} and
 * {@link PayloadContext#writeFramed(PayloadCodec, Object, ByteBuffer)}.
 */
class PayloadFramingTest {

    private final PayloadContext context = PayloadContext.simple();

    private static byte[] member(long id, String unframed) {
        byte[] payload = unframed.getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    @Test
    void schemaKeyIsNullForAbsentZeroAndBytesBackedPayloads() {
        assertThat(Payload.Null.INSTANCE.schemaKey()).isNull();
        assertThat(Payload.Empty.INSTANCE.schemaKey()).isNull();
        assertThat(Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1, 2, 3 })).schemaKey()).isNull();
    }

    @Test
    void framingIsNullForAbsentZeroBytesAndBytesBackedPayloads() {
        assertThat(Payload.Null.INSTANCE.framing()).isNull();
        assertThat(Payload.Empty.INSTANCE.framing()).isNull();
        assertThat(Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1, 2, 3 })).framing()).isNull();
    }

    @Test
    void unframedBytesOnAbsentAndZeroMirrorTheBytesContract() {
        assertThatThrownBy(Payload.Null.INSTANCE::unframedBytes).isInstanceOf(IllegalStateException.class);
        assertThat(Payload.Empty.INSTANCE.unframedBytes().remaining()).isZero();
        ByteBuffer bytes = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        assertThat(Copying.copy(Payload.ofBytes(bytes).unframedBytes())).containsExactly(1, 2, 3);
    }

    @Test
    void framedBytesDefaultsToBytes() {
        assertThatThrownBy(Payload.Null.INSTANCE::framedBytes).isInstanceOf(IllegalStateException.class);
        assertThat(Payload.Empty.INSTANCE.framedBytes().remaining()).isZero();
        assertThat(Copying.copy(Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 9 })).framedBytes())).containsExactly(9);
    }

    @Test
    void aDeframedPayloadCarriesItsIdentityAndFraming() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        ByteBuffer original = ByteBuffer.wrap(member(42L, "olleh"));
        Object entry = new Object();
        Payload payload = Payload.Tree.of(shell, "hello", original, new ContentId(42), "AVRO", entry);
        assertThat(payload.schemaId()).isEqualTo(new ContentId(42));
        assertThat(payload.rawSchemaType()).isEqualTo("AVRO");
        assertThat(payload.resolvedSchema()).isSameAs(entry);
        assertThat(payload.framing()).isNotNull();
        assertThat(payload.framing().family()).isEqualTo("confluent");
        assertThat(payload.framing().prefixLength()).isEqualTo(5);
        assertThat(payload.framing().header()).isNull();
        assertThat(payload.framing().encoding()).isEqualTo("binary");
        assertThat(payload.framing().encode(new ContentId(42))).isEqualTo(new byte[]{ 0, 0, 0, 0, 42 });
        assertThatThrownBy(() -> payload.framing().encode("not a registry id"))
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException.class);
    }

    @Test
    void anUneditedDeframedPayloadServesTheOriginalBytesVerbatim() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        byte[] member = member(42L, "olleh");
        Payload payload = context.writeFramed(shell, "hello", ByteBuffer.wrap(member));
        assertThat(Copying.copy(payload.bytes())).containsExactly(member);
        assertThat(Copying.copy(payload.framedBytes())).containsExactly(member);
        assertThat(shell.writes).isZero(); // no encode happened
    }

    @Test
    void anUneditedDeframedPayloadSlicesThePrefixForUnframedBytes() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        byte[] member = member(42L, "olleh");
        Payload payload = context.writeFramed(shell, "hello", ByteBuffer.wrap(member));
        assertThat(Copying.copy(payload.unframedBytes())).containsExactly("olleh".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void anEditedDeframedPayloadReEncodesAndStillSlicesThePrefix() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        Payload payload = context.writeFramed(shell, "hello",
                ByteBuffer.wrap(member(42L, "olleh")));
        // edit: hand the tree back through write() — a new payload without the original buffer
        Payload edited = context.write(shell, "world");
        assertThat(Copying.copy(edited.bytes())).containsExactly(member(42L, "dlrow"));
        assertThat(Copying.copy(edited.unframedBytes())).containsExactly("dlrow".getBytes(StandardCharsets.UTF_8));
        assertThat(edited.framing()).isNotNull(); // the framing descriptor survives edits
        // an edit through write() rides the tag alone — the carried identity is whoever writes attaches one
        assertThat(edited.schemaId()).isNull();
    }

    @Test
    void unframedBytesDistinguishesPostEditEncodeFromOriginal() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        Payload first = context.writeFramed(shell, "hello", ByteBuffer.wrap(member(42L, "olleh")));
        Payload second = context.writeFramed(shell, "hello", ByteBuffer.wrap(member(42L, "lehllo")));
        // different members with identical prefixes: slicing must honour each payload's own bytes
        assertThat(Copying.copy(first.unframedBytes())).containsExactly("olleh".getBytes(StandardCharsets.UTF_8));
        assertThat(Copying.copy(second.unframedBytes())).containsExactly("lehllo".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void aTreePayloadWrittenThroughPlainWriteReportsNoOriginalButStillReEncodes() {
        ReverseStringCodec plain = ReverseStringCodec.jsonLike();
        Payload payload = context.write(plain, "hello");
        assertThat(Copying.copy(payload.unframedBytes())).isEqualTo("olleh".getBytes(StandardCharsets.UTF_8));
        assertThat(payload.framing()).isNull(); // not a FramedCodec — no framing descriptor
        assertThat(payload.schemaKey()).isNull(); // jsonLike codec is schemaless
    }

    @Test
    void writeFramedFallsBackToWriteWhenNotOverridden() {
        // a context that does not override writeFramed: payload is correct, only the retention is lost
        PayloadContext minimal = new PayloadContext() {
            @Override
            public <T> T read(Payload payload, PayloadCodec<T> codec) {
                return payload.as(codec);
            }

            @Override
            public <T> Payload write(PayloadCodec<T> codec, T tree) {
                return Payload.Tree.of(codec, tree);
            }
        };
        FramedTestCodec shell = new FramedTestCodec(42L);
        ByteBuffer original = ByteBuffer.wrap(member(42L, "olleh"));
        Payload payload = minimal.writeFramed(shell, "hello", original);
        assertThat(payload.framing()).isNotNull();
        // the fallback loses the identity with the retention; the framing descriptor still rides the codec
        assertThat(payload.schemaId()).isNull();
        // no original retained: bytes() comes from the memoized shell re-encode, not the source buffer
        assertThat(Copying.copy(payload.bytes())).containsExactly(member(42L, "olleh"));
        assertThat(Arrays.equals(Copying.copy(payload.bytes()), member(42L, "olleh"))).isTrue();
    }

    @Test
    void taggedReuseStillWorksForAFramedTreeBackedPayload() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        Payload payload = context.writeFramed(shell, "hello", ByteBuffer.wrap(member(42L, "olleh")));
        assertThat(context.read(payload, shell)).isSameAs("hello");
        assertThat(shell.reads).isZero();
    }

    @Test
    void aFramedPipelineParsesEachMemberExactlyOnce() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        byte[] memberBytes = member(42L, "olleh");
        // the head (Deframe): one parse — the only one the member ever pays for
        Payload payload = context.writeFramed(shell, shell.read(ByteBuffer.wrap(memberBytes)),
                ByteBuffer.wrap(memberBytes));
        assertThat(shell.reads).isEqualTo(1);
        // downstream steps read the member with the same codec — tag reuse, never a re-parse
        context.read(payload, shell);
        context.read(payload, shell);
        assertThat(shell.reads).isEqualTo(1);
        // and the boundary serve comes from the retained original, not an encode
        assertThat(Copying.copy(payload.bytes())).containsExactly(member(42L, "olleh"));
        assertThat(shell.writes).isZero();
    }

    @Test
    void theTypedIdentitySurfaceIsWellFormedOnTransitionalPayloads() {
        FramedTestCodec shell = new FramedTestCodec(42L);
        // a Long-tagged tree predates typed identities — reported as no identity, never guessed at
        Payload framed = context.writeFramed(shell, "hello", ByteBuffer.wrap(member(42L, "olleh")));
        assertThat(framed.schemaId()).isNull();
        assertThat(framed.rawSchemaType()).isNull();
        assertThat(framed.resolvedSchema()).isNull();
        // the deprecated accessor still reports the raw tag key verbatim
        assertThat(framed.schemaKey()).isEqualTo(42L);
        // absent and zero cases carry nothing on the new surface either
        assertThat(Payload.Null.INSTANCE.schemaId()).isNull();
        assertThat(Payload.Empty.INSTANCE.schemaId()).isNull();
        assertThat(Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1 })).schemaId()).isNull();
    }
}
