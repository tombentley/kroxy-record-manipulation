/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic.validate;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.ContentId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroValidationTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";
    private static final String AVRO_WIDGET_AB = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"},"
            + "{\"name\":\"b\",\"type\":\"string\"}]}";

    private static byte[] encodeAvro(String schemaString, String fieldName, Object value) {
        Schema schema = new Schema.Parser().parse(schemaString);
        GenericData.Record record = new GenericData.Record(schema);
        record.put(fieldName, value);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            GenericDatumWriter<GenericData.Record> writer = new GenericDatumWriter<>(schema);
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(record, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private static SchemaEntry avroEntry(int id, String schemaText) {
        ContentId typedId = new ContentId(id);
        return SchemaEntry.of(typedId, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE,
                new AvroSchemaCompiler().compile(typedId, schemaText)), Map.of());
    }

    @Test
    void avroConformingPayloadYieldsNoProblems() {
        SchemaEntry entry = avroEntry(41, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        assertThat(AvroValidation.validateAvro(entry, ByteBuffer.wrap(bytes))).isEmpty();
        AvroValidation.requireAvroConforms(entry, ByteBuffer.wrap(bytes)); // no throw
    }

    @Test
    void avroPayloadMissingFieldFailsToConform() {
        SchemaEntry stricter = avroEntry(42, AVRO_WIDGET_AB);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        List<String> problems = AvroValidation.validateAvro(stricter, ByteBuffer.wrap(bytes));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("ContentId(42)");
        assertThatThrownBy(() -> AvroValidation.requireAvroConforms(stricter, ByteBuffer.wrap(bytes)))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(42)");
    }

    @Test
    void avroTrailingGarbageFailsToConform() {
        SchemaEntry entry = avroEntry(43, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withGarbage = new byte[bytes.length + 2];
        System.arraycopy(bytes, 0, withGarbage, 0, bytes.length);
        withGarbage[bytes.length] = 0x01;
        withGarbage[bytes.length + 1] = 0x02;

        List<String> problems = AvroValidation.validateAvro(entry, ByteBuffer.wrap(withGarbage));

        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("trailing").contains("ContentId(43)");
        assertThatThrownBy(() -> AvroValidation.requireAvroConforms(entry, ByteBuffer.wrap(withGarbage)))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("trailing");
    }

    @Test
    void avroEmptyPayloadFailsToConform() {
        SchemaEntry entry = avroEntry(44, AVRO_WIDGET);
        List<String> problems = AvroValidation.validateAvro(entry, ByteBuffer.wrap(new byte[0]));
        assertThat(problems).hasSize(1);
    }

    private static final String AVRO_NULL_ITEMS = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"items\",\"type\":{\"type\":\"array\",\"items\":\"null\"}}]}";

    private static byte[] avroArrayOfNulls(long declaredCount) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            encoder.writeArrayStart();
            encoder.setItemCount(declaredCount);
            // no items are written — null-element arrays encode no payload per element
            encoder.writeArrayEnd();
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    @Test
    void avroNullItemBombFailsFastWithoutAllocation() {
        // a 5-byte payload declaring 60,000,000 zero-byte nulls would pre-size a 60M Object array in a naive reader
        SchemaEntry entry = avroEntry(60, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(60_000_000L);
        assertThat(bomb.length).isLessThan(16);

        List<String> problems = AvroValidation.validateAvro(entry, ByteBuffer.wrap(bomb));

        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("ContentId(60)");
        assertThat(problems.get(0)).containsIgnoringCase("array/map elements");
    }

    @Test
    void avroItemBudgetIsEnforcedAndCanBeRelaxed() {
        SchemaEntry entry = avroEntry(61, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(2_000_000L);

        // over the default bound
        assertThat(AvroValidation.validateAvro(entry, ByteBuffer.wrap(bomb))).hasSize(1);
        // relaxed to zero (no bound): a 2M-null walk allocates nothing and conforms
        assertThat(AvroValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 0)).isEmpty();
        // relaxed to exactly the declared size: conforms
        assertThat(AvroValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 2_000_000L)).isEmpty();
        // relaxed only partially: still fails
        assertThat(AvroValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 1_999_999L)).hasSize(1);
    }

    @Test
    void avroEnumOrdinalOutOfRangeFailsToConform() {
        String enumSchema = "{\"type\":\"record\",\"name\":\"R\",\"fields\":["
                + "{\"name\":\"k\",\"type\":{\"type\":\"enum\",\"name\":\"Suit\",\"symbols\":[\"CLUBS\",\"SPADES\"]}}]}";
        SchemaEntry entry = avroEntry(62, enumSchema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            encoder.writeEnum(2); // one past the last symbol
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<String> problems = AvroValidation.validateAvro(entry, ByteBuffer.wrap(out.toByteArray()));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("enum").contains("ordinal 2");
    }

    @Test
    void avroUnionIndexOutOfRangeFailsToConform() {
        String unionSchema = "{\"type\":\"record\",\"name\":\"R\",\"fields\":["
                + "{\"name\":\"v\",\"type\":[\"null\",\"int\"]}]}";
        SchemaEntry entry = avroEntry(63, unionSchema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            encoder.writeIndex(5); // one past the last branch
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<String> problems = AvroValidation.validateAvro(entry, ByteBuffer.wrap(out.toByteArray()));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("union index 5");
    }

    @Test
    void jsonEntryFailsClosedAsContentFailure() {
        // an entry with no avro-generic flavor is a content failure (permanent), never an exception type lie
        SchemaEntry jsonOnly = SchemaEntry.of(new ContentId(45), "JSON",
                Map.of(TreeType.Jackson2.INSTANCE, "json-artifact"), Map.of());
        assertThatThrownBy(() -> AvroValidation.validateAvro(jsonOnly, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(45)");
    }

    @Test
    void unsupportedEntryFailsAsContentFailure() {
        SchemaEntry unsupported = SchemaEntry.unsupported(new ContentId(46), "PROTOBUF");
        assertThatThrownBy(() -> AvroValidation.validateAvro(unsupported, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF");
    }

    @Test
    void failedFlavorFailsClosedAsContentFailure() {
        // a flavor that failed to compile at fetch time is recorded; its consumers fail closed naming the flavor
        SchemaEntry entry = SchemaEntry.of(new ContentId(64), "AVRO", Map.of(),
                Map.of(TreeType.AvroGeneric.INSTANCE, new RegistryContentException("compile blew up")));
        assertThatThrownBy(() -> AvroValidation.validateAvro(entry, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("avro-generic");
    }

    @Test
    void nullArgumentsAreRejected() {
        SchemaEntry avro = avroEntry(62, AVRO_WIDGET);
        assertThatThrownBy(() -> AvroValidation.validateAvro(null, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AvroValidation.validateAvro(avro, null))
                .isInstanceOf(NullPointerException.class);
    }
}
