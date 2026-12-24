/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeaderFramingTest {

    @Test
    void readDecodesAFourByteBigEndianId() {
        ByteBuffer value = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 });
        assertThat(HeaderFraming.read(value, "__value_schema_id", HeaderFraming.INT32_BYTES)).isEqualTo(42L);
    }

    @Test
    void readDecodesAnEightByteBigEndianId() {
        ByteBuffer value = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 0, 0, 0, 1, 0 });
        assertThat(HeaderFraming.read(value, "apicurio.value.contentId", HeaderFraming.INT64_BYTES)).isEqualTo(256L);
    }

    @Test
    void readSignExtendsAFourByteId() {
        ByteBuffer value = ByteBuffer.wrap(new byte[]{ (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF });
        assertThat(HeaderFraming.read(value, "__value_schema_id", HeaderFraming.INT32_BYTES)).isEqualTo(-1L);
    }

    @Test
    void readRejectsANullValuedHeader() {
        assertThatThrownBy(() -> HeaderFraming.read(null, "__value_schema_id", HeaderFraming.INT32_BYTES))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__value_schema_id'")
                .hasMessageContaining("null-valued");
    }

    @Test
    void readRejectsAWrongLengthHeader() {
        assertThatThrownBy(() -> HeaderFraming.read(ByteBuffer.wrap(new byte[]{ 1, 2, 3 }), "__key_schema_id",
                HeaderFraming.INT32_BYTES))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__key_schema_id'")
                .hasMessageContaining("3 bytes");
    }

    @Test
    void readRejectsAnOversizedHeader() {
        assertThatThrownBy(() -> HeaderFraming.read(ByteBuffer.allocate(16), "h", HeaderFraming.INT64_BYTES))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("16 bytes");
    }

    @Test
    void readRejectsAnUnsupportedWidth() {
        assertThatThrownBy(() -> HeaderFraming.read(ByteBuffer.wrap(new byte[]{ 1 }), "h", 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("idBytes");
    }

    @Test
    void encodeRoundTripsAFourByteId() {
        byte[] encoded = HeaderFraming.encode(42, HeaderFraming.INT32_BYTES);
        assertThat(encoded).containsExactly(0, 0, 0, 42);
        assertThat(HeaderFraming.read(ByteBuffer.wrap(encoded), "h", HeaderFraming.INT32_BYTES)).isEqualTo(42L);
    }

    @Test
    void encodeRoundTripsAnEightByteId() {
        byte[] encoded = HeaderFraming.encode(0x0100000000L, HeaderFraming.INT64_BYTES);
        assertThat(encoded).containsExactly(0, 0, 0, 1, 0, 0, 0, 0);
        assertThat(HeaderFraming.read(ByteBuffer.wrap(encoded), "h", HeaderFraming.INT64_BYTES)).isEqualTo(0x0100000000L);
    }

    @Test
    void encodeRejectsAnIdTooWideForFourBytes() {
        assertThatThrownBy(() -> HeaderFraming.encode(4294967296L, HeaderFraming.INT32_BYTES))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("does not fit");
    }

    @Test
    void checkWidthRejectsUnsupportedWidths() {
        HeaderFraming.checkWidth(4);
        HeaderFraming.checkWidth(8);
        assertThatThrownBy(() -> HeaderFraming.checkWidth(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HeaderFraming.checkWidth(16)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void encodeIdProducesTheFiveByteConfluentPrefix() {
        assertThat(ConfluentFraming.encodeId(42L)).containsExactly(0, 0, 0, 0, 42);
        assertThatThrownBy(() -> ConfluentFraming.encodeId(Integer.MAX_VALUE + 1L))
                .isInstanceOf(PermanentTransformException.class);
    }
}
