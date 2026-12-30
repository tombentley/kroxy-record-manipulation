/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The framing shells around the Avro codecs: round trips, tags, framing descriptors and byte fidelity.
 */
class AvroFramedShellsTest {

    private static final String SCHEMA_JSON = "{\"type\":\"record\",\"name\":\"R\",\"fields\":"
            + "[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"}]}";

    private static final Schema SCHEMA = new Schema.Parser().parse(SCHEMA_JSON);

    private static GenericRecord datum() {
        GenericData.Record record = new GenericData.Record(SCHEMA);
        record.put("id", 42);
        record.put("name", "tofu");
        return record;
    }

    private static byte[] binary(GenericRecord record) {
        org.apache.avro.generic.GenericDatumWriter<GenericRecord> writer = new org.apache.avro.generic.GenericDatumWriter<>(SCHEMA);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try {
            var encoder = org.apache.avro.io.EncoderFactory.get().binaryEncoder(out, null);
            writer.write(record, encoder);
            encoder.flush();
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    private static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    @Test
    void confluentShellRoundTripsTheDatum() {
        ConfluentAvroGenericCodec shell = new ConfluentAvroGenericCodec(42L, SCHEMA);
        GenericRecord record = datum();
        ByteBuffer written = shell.write(record);
        assertThat(written.remaining()).isEqualTo(5 + binary(record).length);
        GenericRecord back = (GenericRecord) shell.read(written);
        assertThat(back).isEqualTo(record);
    }

    @Test
    void confluentShellWriteMatchesTheReferenceEncoding() {
        ConfluentAvroGenericCodec shell = new ConfluentAvroGenericCodec(42L, SCHEMA);
        assertThat(shell.write(datum()).array()).containsExactly(frame(42L, binary(datum())));
    }

    @Test
    void confluentShellRejectsUnframedBytes() {
        ConfluentAvroGenericCodec shell = new ConfluentAvroGenericCodec(42L, SCHEMA);
        assertThatThrownBy(() -> shell.read(ByteBuffer.wrap(binary(datum()))))
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException.class);
    }

    @Test
    void headerShellRoundTripsTheDatumWithoutAnyPrefix() {
        HeaderAvroGenericCodec shell = new HeaderAvroGenericCodec(42L, SCHEMA, "__value_schema_id", 4);
        GenericRecord record = datum();
        ByteBuffer written = shell.write(record);
        assertThat(written.remaining()).isEqualTo(binary(record).length);
        assertThat(written.array()).containsExactly(binary(record));
        assertThat((GenericRecord) shell.read(written)).isEqualTo(record);
    }

    @Test
    void shellsAreTaggedByClassAndId() {
        CodecTag confluent = new ConfluentAvroGenericCodec(42L, SCHEMA).tag();
        CodecTag header = new HeaderAvroGenericCodec(42L, SCHEMA, "h", 4).tag();
        assertThat(confluent).isEqualTo(new CodecTag(ConfluentAvroGenericCodec.class, 42L));
        assertThat(header).isEqualTo(new CodecTag(HeaderAvroGenericCodec.class, 42L));
        assertThat(confluent.codec()).isNotEqualTo(header.codec());
        // same class, different id — different tag
        assertThat(confluent).isNotEqualTo(new CodecTag(ConfluentAvroGenericCodec.class, 43L));
    }

    @Test
    void shellsReportTheirFramingDescriptors() {
        ConfluentAvroGenericCodec confluent = new ConfluentAvroGenericCodec(42L, SCHEMA);
        assertThat(confluent.framing().family()).isEqualTo("confluent");
        assertThat(confluent.framing().prefixLength()).isEqualTo(5);
        assertThat(confluent.framing().header()).isNull();
        assertThat(confluent.framing().idBytes()).isEqualTo(4);
        assertThat(confluent.framing().encoding()).isEqualTo("binary");
        assertThat(confluent.framing().encode(42L)).containsExactly(0, 0, 0, 0, 42);

        HeaderAvroGenericCodec header = new HeaderAvroGenericCodec(7L, SCHEMA, "__key_schema_id", 8);
        assertThat(header.framing().family()).isEqualTo("header");
        assertThat(header.framing().prefixLength()).isZero();
        assertThat(header.framing().header()).isEqualTo("__key_schema_id");
        assertThat(header.framing().idBytes()).isEqualTo(8);
        assertThat(header.framing().encoding()).isEqualTo("binary");
        assertThat(header.framing().encode(7L)).containsExactly(0, 0, 0, 0, 0, 0, 0, 7);

        HeaderAvroGenericCodec header32 = new HeaderAvroGenericCodec(7L, SCHEMA, "h", 4);
        assertThat(header32.framing().encode(7L)).containsExactly(0, 0, 0, 7);
        assertThatThrownBy(() -> header32.framing().encode("nope"))
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException.class);
    }

    @Test
    void avroJsonShellsRoundTripTheDatum() {
        ConfluentAvroJsonCodec binaryShell = new ConfluentAvroJsonCodec(42L, SCHEMA);
        assertThat(binaryShell.framing().encoding()).isEqualTo("json");
        ByteBuffer json = binaryShell.write(datum());
        assertThat(new String(json.array(), 5, json.remaining() - 5, StandardCharsets.UTF_8))
                .isEqualTo("{\"id\":42,\"name\":\"tofu\"}");
        assertThat((GenericRecord) binaryShell.read(json)).isEqualTo(datum());

        HeaderAvroJsonCodec headerShell = new HeaderAvroJsonCodec(42L, SCHEMA, "h", 4);
        assertThat(headerShell.framing().encoding()).isEqualTo("json");
        assertThat((GenericRecord) headerShell.read(headerShell.write(datum()))).isEqualTo(datum());
    }

    @Test
    void codecForSelectsByFamilyAndEncoding() {
        var framingConfluent = new ConfluentAvroGenericCodec(42L, SCHEMA).framing();
        assertThat(AvroFramedShells.codecFor(framingConfluent, 42L, SCHEMA, "binary"))
                .isInstanceOf(ConfluentAvroGenericCodec.class);
        assertThat(AvroFramedShells.codecFor(framingConfluent, 42L, SCHEMA, "json"))
                .isInstanceOf(ConfluentAvroJsonCodec.class);
        var framingHeader = new HeaderAvroJsonCodec(42L, SCHEMA, "h", 4).framing();
        assertThat(AvroFramedShells.codecFor(framingHeader, 42L, SCHEMA, "binary"))
                .isInstanceOf(HeaderAvroGenericCodec.class);
        assertThat(AvroFramedShells.codecFor(framingHeader, 42L, SCHEMA, "json"))
                .isInstanceOf(HeaderAvroJsonCodec.class);
        assertThat(AvroFramedShells.codecFor(framingHeader, 42L, SCHEMA, "weird")).isNull();
    }

    @Test
    void tagReuseReturnsTheCarriedDatumWithoutParsing() {
        ConfluentAvroGenericCodec shell = new ConfluentAvroGenericCodec(42L, SCHEMA);
        PayloadContext context = PayloadContext.simple();
        GenericRecord record = datum();
        Payload payload = context.write(shell, record);
        Object tree = context.read(payload, shell);
        assertThat(tree).isSameAs(record);
    }

    @Test
    void byteIdenticalReEncodeThroughTheShellMatchesTheReference() throws Exception {
        // a datum decoded from the wire re-encodes byte-identically through the inner codec
        byte[] member = frame(42L, binary(datum()));
        ConfluentAvroGenericCodec shell = new ConfluentAvroGenericCodec(42L, SCHEMA);
        GenericRecord back = (GenericRecord) shell.read(ByteBuffer.wrap(member));
        assertThat(shell.write(back).array()).containsExactly(member);
        // and through Avro's own reader/writer as a cross-check
        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(SCHEMA);
        GenericRecord parsed = reader.read(null, DecoderFactory.get().binaryDecoder(binary(datum()), null));
        assertThat(new AvroGenericCodec(SCHEMA).write(parsed).array()).containsExactly(binary(parsed));
    }
}
