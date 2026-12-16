/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluentFramingTest {

    private static final byte[] HELLO = "hello".getBytes(StandardCharsets.UTF_8);

    @Test
    void readFramesAnOffsetViewWithoutConsumingIt() {
        ByteBuffer backing = ByteBuffer.allocate(2 + ConfluentFraming.HEADER_BYTES + HELLO.length);
        backing.put((byte) 0xAA).put((byte) 0xBB); // prefix garbage the caller is not interested in
        backing.put(ConfluentFraming.MAGIC);
        backing.putInt(201);
        backing.put(HELLO);
        backing.flip();
        backing.position(2);
        ByteBuffer view = backing.slice(); // positioned at 0, remaining = header + payload, shares memory

        ConfluentFraming.Frame frame = ConfluentFraming.read(view);

        assertThat(frame).isNotNull();
        assertThat(frame.schemaId()).isEqualTo(201);
        assertThat(view.position()).isZero(); // the source view is not consumed
        assertThat(frame.payload().position()).isZero();
        byte[] payload = new byte[frame.payload().remaining()];
        frame.payload().get(payload);
        assertThat(payload).isEqualTo(HELLO);
    }

    @Test
    void framePayloadSharesMemoryWithTheSource() {
        ByteBuffer buffer = ByteBuffer.allocate(ConfluentFraming.HEADER_BYTES + HELLO.length);
        buffer.put(ConfluentFraming.MAGIC);
        buffer.putInt(7);
        buffer.put(HELLO);
        buffer.flip();
        int payloadStart = buffer.arrayOffset() + ConfluentFraming.HEADER_BYTES;

        ConfluentFraming.Frame frame = ConfluentFraming.read(buffer);

        assertThat(frame).isNotNull();
        // zero-copy: the payload view indexes the same backing array
        assertThat(frame.payload().array()).isSameAs(buffer.array());
        assertThat(frame.payload().arrayOffset()).isEqualTo(payloadStart);
    }

    @Test
    void readReturnsNullForShortBuffers() {
        assertThat(ConfluentFraming.read(ByteBuffer.allocate(0))).isNull();
        for (int size = 1; size < ConfluentFraming.HEADER_BYTES; size++) {
            ByteBuffer buffer = ByteBuffer.allocate(size);
            buffer.put(ConfluentFraming.MAGIC);
            buffer.rewind();
            assertThat(ConfluentFraming.read(buffer)).isNull();
        }
    }

    @Test
    void readReturnsNullForWrongMagic() {
        ByteBuffer buffer = ByteBuffer.allocate(ConfluentFraming.HEADER_BYTES + 1);
        buffer.put((byte) 0x01);
        buffer.putInt(42);
        buffer.put((byte) 'x');
        buffer.flip();
        assertThat(ConfluentFraming.read(buffer)).isNull();
    }

    @Test
    void readAcceptsEmptyPayload() {
        ByteBuffer buffer = ByteBuffer.allocate(ConfluentFraming.HEADER_BYTES);
        buffer.put(ConfluentFraming.MAGIC);
        buffer.putInt(99);
        buffer.flip();
        ConfluentFraming.Frame frame = ConfluentFraming.read(buffer);
        assertThat(frame).isNotNull();
        assertThat(frame.schemaId()).isEqualTo(99);
        assertThat(frame.payload().remaining()).isZero();
    }

    @Test
    void readRejectsNullBuffer() {
        assertThatThrownBy(() -> ConfluentFraming.read(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void writeProducesTheGoldenWireBytes() {
        ByteBuffer out = ConfluentFraming.write(201, ByteBuffer.wrap(HELLO));
        byte[] expected = { 0x00, 0x00, 0x00, 0x00, (byte) 0xC9,
                'h', 'e', 'l', 'l', 'o' };
        byte[] actual = new byte[out.remaining()];
        out.get(actual);
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void writeWritesTheIdAsBigEndianSignedInt32() {
        assertThat(ConfluentFraming.write(-1, ByteBuffer.allocate(0)).array())
                .containsExactly(0x00, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF);
        assertThat(ConfluentFraming.write(Integer.MAX_VALUE, ByteBuffer.allocate(0)).array())
                .containsExactly(0x00, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF);
        assertThat(ConfluentFraming.write(0, ByteBuffer.allocate(0)).array())
                .containsExactly(0x00, 0x00, 0x00, 0x00, 0x00);
    }

    @Test
    void writeReturnsANewBufferCarryingEnvelopeThenPayload() {
        ByteBuffer payload = ByteBuffer.wrap(HELLO);
        ByteBuffer out = ConfluentFraming.write(314, payload);
        assertThat(out.remaining()).isEqualTo(ConfluentFraming.HEADER_BYTES + HELLO.length);
        assertThat(out.array()).isNotSameAs(HELLO);
        // input position untouched
        assertThat(payload.position()).isZero();
    }

    @Test
    void writeRoundTripsThroughRead() {
        ByteBuffer framed = ConfluentFraming.write(7, ByteBuffer.wrap(HELLO));
        ConfluentFraming.Frame frame = ConfluentFraming.read(framed);
        assertThat(frame).isNotNull();
        assertThat(frame.schemaId()).isEqualTo(7);
        byte[] payload = new byte[frame.payload().remaining()];
        frame.payload().get(payload);
        assertThat(payload).isEqualTo(HELLO);
    }

    @Test
    void writeRejectsNullPayload() {
        assertThatThrownBy(() -> ConfluentFraming.write(1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void frameRejectsNullPayload() {
        assertThatThrownBy(() -> new ConfluentFraming.Frame(1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void frameNormalizesPayloadToPositionZeroSharingMemory() {
        ByteBuffer buffer = ByteBuffer.allocate(HELLO.length + 3);
        buffer.put(new byte[]{ 1, 2, 3 });
        buffer.put(HELLO);
        buffer.flip();
        buffer.position(3);
        ByteBuffer sub = buffer.slice();
        sub.position(1); // caller hands us a mid-position view

        ConfluentFraming.Frame frame = new ConfluentFraming.Frame(9, sub);

        assertThat(frame.payload().position()).isZero();
        assertThat(frame.payload().remaining()).isEqualTo(HELLO.length - 1);
        assertThat(frame.payload().array()).isSameAs(buffer.array());
    }

    @Test
    void frameToStringDoesNotDumpPayloadBytes() {
        ConfluentFraming.Frame frame = ConfluentFraming.read(ConfluentFraming.write(5, ByteBuffer.wrap(HELLO)));
        assertThat(frame).isNotNull();
        assertThat(frame.toString()).contains("schemaId=5").doesNotContain("hello");
    }

    @Test
    void requireReturnsFrameForFramedInput() {
        ByteBuffer framed = ConfluentFraming.write(55, ByteBuffer.wrap(HELLO));
        ConfluentFraming.Frame frame = ConfluentFraming.require(framed);
        assertThat(frame.schemaId()).isEqualTo(55);
    }

    @Test
    void requireThrowsPermanentForUnframedInput() {
        ByteBuffer unframed = ByteBuffer.wrap(new byte[]{ 'x', 'y', 'z' });
        assertThatThrownBy(() -> ConfluentFraming.require(unframed))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("Confluent wire format");
    }

    @Test
    void requireWithWhatAttributesTheFailureToTheMember() {
        ByteBuffer unframed = ByteBuffer.wrap(new byte[]{ 'x', 'y', 'z', 'w', 'v', 'u' });
        assertThatThrownBy(() -> ConfluentFraming.require(unframed, "record value"))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("record value")
                .hasMessageContaining("Confluent wire format");
    }

    @Test
    void requireRejectsNullWhat() {
        ByteBuffer framed = ConfluentFraming.write(55, ByteBuffer.wrap(HELLO));
        assertThatThrownBy(() -> ConfluentFraming.require(framed, null))
                .isInstanceOf(NullPointerException.class);
    }
}
