/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.SacrificialServer;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaValidationTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";
    private static final String AVRO_WIDGET_AB = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"},"
            + "{\"name\":\"b\",\"type\":\"string\"}]}";

    private static final String JSON_OBJECT = "{ \"type\": \"object\", \"properties\": { \"a\": { \"type\": \"integer\" } }, \"required\": [\"a\"] }";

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

    private static ByteBuffer utf8(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static SchemaEntry avroEntry(int id, String schemaText) {
        return SchemaEntry.compiled(id, "AVRO", new AvroSchemaCompiler().compile(id, schemaText));
    }

    private static SchemaEntry jsonEntry(int id, String schemaText) {
        return SchemaEntry.compiled(id, "JSON", new JsonSchemaCompiler().compile(id, schemaText));
    }

    // ---------- Avro ----------

    @Test
    void avroConformingPayloadYieldsNoProblems() {
        SchemaEntry entry = avroEntry(41, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        assertThat(SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bytes))).isEmpty();
        SchemaValidation.requireAvroConforms(entry, ByteBuffer.wrap(bytes)); // no throw
    }

    @Test
    void avroPayloadMissingFieldFailsToConform() {
        SchemaEntry stricter = avroEntry(42, AVRO_WIDGET_AB);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        List<String> problems = SchemaValidation.validateAvro(stricter, ByteBuffer.wrap(bytes));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("schema id 42");
        assertThatThrownBy(() -> SchemaValidation.requireAvroConforms(stricter, ByteBuffer.wrap(bytes)))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 42");
    }

    @Test
    void avroTrailingGarbageFailsToConform() {
        SchemaEntry entry = avroEntry(43, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withGarbage = new byte[bytes.length + 2];
        System.arraycopy(bytes, 0, withGarbage, 0, bytes.length);
        withGarbage[bytes.length] = 0x01;
        withGarbage[bytes.length + 1] = 0x02;

        List<String> problems = SchemaValidation.validateAvro(entry, ByteBuffer.wrap(withGarbage));

        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("trailing").contains("schema id 43");
        assertThatThrownBy(() -> SchemaValidation.requireAvroConforms(entry, ByteBuffer.wrap(withGarbage)))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("trailing");
    }

    @Test
    void avroEmptyPayloadFailsToConform() {
        SchemaEntry entry = avroEntry(44, AVRO_WIDGET);
        List<String> problems = SchemaValidation.validateAvro(entry, ByteBuffer.wrap(new byte[0]));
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

        List<String> problems = SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bomb));

        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("schema id 60");
        assertThat(problems.get(0)).containsIgnoringCase("array/map elements");
    }

    @Test
    void avroItemBudgetIsEnforcedAndCanBeRelaxed() {
        SchemaEntry entry = avroEntry(61, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(2_000_000L);

        // over the default bound
        assertThat(SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bomb))).hasSize(1);
        // relaxed to zero (no bound): a 2M-null walk allocates nothing and conforms
        assertThat(SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 0)).isEmpty();
        // relaxed to exactly the declared size: conforms
        assertThat(SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 2_000_000L)).isEmpty();
        // relaxed only partially: still fails
        assertThat(SchemaValidation.validateAvro(entry, ByteBuffer.wrap(bomb), 1_999_999L)).hasSize(1);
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
        List<String> problems = SchemaValidation.validateAvro(entry, ByteBuffer.wrap(out.toByteArray()));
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
        List<String> problems = SchemaValidation.validateAvro(entry, ByteBuffer.wrap(out.toByteArray()));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("union index 5");
    }

    @Test
    void avroValidatorRejectsJsonEntry() {
        SchemaEntry json = jsonEntry(45, JSON_OBJECT);
        assertThatThrownBy(() -> SchemaValidation.validateAvro(json, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schema id 45");
    }

    @Test
    void unsupportedEntryFailsAsContentFailureForBothValidators() {
        SchemaEntry unsupported = SchemaEntry.unsupported(46, "PROTOBUF");
        assertThatThrownBy(() -> SchemaValidation.validateAvro(unsupported, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF");
        assertThatThrownBy(() -> SchemaValidation.validateJson(unsupported, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF");
    }

    // ---------- JSON ----------

    @Test
    void jsonConformingPayloadYieldsNoProblems() {
        SchemaEntry entry = jsonEntry(51, JSON_OBJECT);
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": 1}"))).isEmpty();
        SchemaValidation.requireJsonConforms(entry, utf8("{\"a\": 1}")); // no throw
    }

    @Test
    void jsonViolatingPayloadYieldsProblems() {
        SchemaEntry entry = jsonEntry(52, JSON_OBJECT);
        List<String> problems = SchemaValidation.validateJson(entry, utf8("{\"b\": 1}"));
        assertThat(problems).isNotEmpty();
        assertThat(problems.get(0)).contains("schema id 52");
        assertThatThrownBy(() -> SchemaValidation.requireJsonConforms(entry, utf8("{\"b\": 1}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 52");
    }

    @Test
    void jsonWrongValueTypeYieldsProblems() {
        SchemaEntry entry = jsonEntry(53, JSON_OBJECT);
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": \"not-an-integer\"}")))
                .isNotEmpty();
    }

    @Test
    void jsonPayloadThatIsNotJsonYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(54, JSON_OBJECT);
        List<String> problems = SchemaValidation.validateJson(entry, utf8("not json {"));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("schema id 54");
    }

    @Test
    void jsonEmptyPayloadYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(55, JSON_OBJECT);
        assertThat(SchemaValidation.validateJson(entry, ByteBuffer.wrap(new byte[0]))).hasSize(1);
    }

    @Test
    void jsonPayloadWithTrailingGarbageYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(56, JSON_OBJECT);
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": 1} garbage")))
                .hasSize(1)
                .allSatisfy(problem -> assertThat(problem).contains("schema id 56"));
    }

    @Test
    void jsonPayloadWithConcatenatedDocumentsYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(57, JSON_OBJECT);
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": 1}{\"a\": 2}")))
                .hasSize(1);
    }

    @Test
    void jsonPayloadWithDuplicateKeysFailsToConform() {
        // a downstream first-wins parser would see {"role":"admin"}; last-wins validation alone would wave it through
        SchemaEntry entry = jsonEntry(58, "{ \"type\": \"object\", \"properties\": { \"role\": {\"type\":\"string\"} }, \"required\": [\"role\"] }");
        List<String> problems = SchemaValidation.validateJson(entry, utf8("{\"role\":\"admin\",\"role\":\"user\"}"));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("schema id 58").containsIgnoringCase("duplicate");
    }

    @Test
    void jsonPayloadThatIsNotUtf8FailsToConform() {
        SchemaEntry entry = jsonEntry(59, JSON_OBJECT);
        byte[] utf16 = "{\"a\": 1}".getBytes(StandardCharsets.UTF_16LE); // no BOM: a UTF-16LE document, ambiguous with UTF-8
        assertThat(SchemaValidation.validateJson(entry, ByteBuffer.wrap(utf16)))
                .hasSize(1)
                .allSatisfy(problem -> assertThat(problem).contains("schema id 59"));
    }

    @Test
    void jsonSchemaWithRemoteRefNeverFetchesIt() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            String remoteRef = "{ \"type\": \"object\", \"properties\": { "
                    + "\"a\": { \"$ref\": \"" + remote.baseUrl() + "/remote.json\" } } }";
            SchemaEntry entry = jsonEntry(58, remoteRef);
            List<String> problems = SchemaValidation.validateJson(entry, utf8("{\"a\": 1}"));
            assertThat(problems).hasSize(1);
            assertThat(problems.get(0)).contains("schema id 58").contains("not allowed to be loaded");
            assertThatThrownBy(() -> SchemaValidation.requireJsonConforms(entry, utf8("{\"a\": 1}")))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("not allowed to be loaded");
            assertThat(remote.hitCount()).isZero();
        }
    }

    @Test
    void jsonSchemaWithLocalRefsCompilesAndValidates() {
        String localRef = "{ \"type\": \"object\", \"properties\": {"
                + " \"a\": { \"$ref\": \"#/$defs/positive\" } },"
                + " \"$defs\": { \"positive\": { \"type\": \"integer\", \"minimum\": 1 } } }";
        SchemaEntry entry = jsonEntry(59, localRef);
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": 1}"))).isEmpty();
        assertThat(SchemaValidation.validateJson(entry, utf8("{\"a\": -1}"))).isNotEmpty();
    }

    @Test
    void jsonValidatorRejectsAvroEntry() {
        SchemaEntry avro = avroEntry(60, AVRO_WIDGET);
        assertThatThrownBy(() -> SchemaValidation.validateJson(avro, utf8("{}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schema id 60");
    }

    // ---------- shared ----------

    @Test
    void requireVariantsJoinProblemsIntoTheContentException() {
        SchemaEntry entry = jsonEntry(61, JSON_OBJECT);
        assertThatThrownBy(() -> SchemaValidation.requireJsonConforms(entry, utf8("{\"b\": 1}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 61");
    }

    @Test
    void nullArgumentsAreRejected() {
        SchemaEntry avro = avroEntry(62, AVRO_WIDGET);
        SchemaEntry json = jsonEntry(63, JSON_OBJECT);
        assertThatThrownBy(() -> SchemaValidation.validateAvro(null, ByteBuffer.wrap(new byte[0])))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SchemaValidation.validateAvro(avro, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SchemaValidation.validateJson(json, null))
                .isInstanceOf(NullPointerException.class);
    }
}
