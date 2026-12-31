/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.core.schema.TreeType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroSchemaParserTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";
    private static final String AVRO_WIDGET_AB = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"},"
            + "{\"name\":\"b\",\"type\":\"string\"}]}";
    private static final String AVRO_NULL_ITEMS = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"items\",\"type\":{\"type\":\"array\",\"items\":\"null\"}}]}";

    private static SchemaEntry avroEntry(int id, String schemaText) {
        ContentId typedId = new ContentId(id);
        return SchemaEntry.of(typedId, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE,
                new AvroSchemaCompiler().compile(typedId, schemaText)), Map.of());
    }

    private static PayloadParser<Object> parserFor(int id, String schemaText) {
        SchemaEntry entry = avroEntry(id, schemaText);
        @SuppressWarnings("unchecked")
        PayloadParser<Object> parser = (PayloadParser<Object>) entry.compiledAs(PayloadParser.class, TreeType.AvroGeneric.INSTANCE);
        return parser;
    }

    private static byte[] encodeAvro(String schemaString, String fieldName, Object value) {
        Schema schema = new Schema.Parser().parse(schemaString);
        GenericData.Record record = new GenericData.Record(schema);
        record.put(fieldName, value);
        return encode(schema, record);
    }

    private static byte[] encode(Schema schema, Object datum) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            GenericDatumWriter<Object> writer = new GenericDatumWriter<>(schema);
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(datum, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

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

    private static List<ValidationProblem> problemsOf(Result<Object> result) {
        assertThat(result).isInstanceOf(Result.Problems.class);
        return ((Result.Problems<Object>) result).problems();
    }

    // --- exit gate: conforming member -------------------------------------------------------------

    @Test
    void conformingDatumYieldsValueCarryingTheParsedTreeAndExposesTheSchema() {
        SchemaEntry entry = avroEntry(71, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);

        // the pipeline path: the artifact rides behind PayloadParser, identified by the tree token
        @SuppressWarnings("unchecked")
        PayloadParser<Object> parser = (PayloadParser<Object>) entry.compiledAs(PayloadParser.class, TreeType.AvroGeneric.INSTANCE);
        Result<Object> result = parser.parse(ByteBuffer.wrap(bytes), ParseOptions.DEFAULT);
        assertThat(result).isInstanceOf(Result.Value.class);
        Object root = ((Result.Value<Object>) result).root();
        assertThat(root).isInstanceOf(GenericData.Record.class);
        assertThat(((GenericData.Record) root).get("a")).isEqualTo(7);

        // the codec plan's typed view: the concrete artifact carries the compiled Schema
        AvroSchemaParser artifact = entry.compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE);
        assertThat(artifact.schema().getFullName()).isEqualTo("Widget");
    }

    @Test
    void valueTypeRootsParseToo() {
        PayloadParser<Object> parser = parserFor(72, "\"int\"");
        Result<Object> result = parser.parse(ByteBuffer.wrap(new byte[]{ 0x0E }), ParseOptions.DEFAULT); // zig-zag 7
        assertThat(result).isInstanceOf(Result.Value.class);
        assertThat(((Result.Value<Object>) result).root()).isEqualTo(7);
    }

    @Test
    void wrongFieldTypeFailsToConform() {
        SchemaEntry stricter = avroEntry(73, AVRO_WIDGET_AB);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        @SuppressWarnings("unchecked")
        PayloadParser<Object> parser = (PayloadParser<Object>) stricter.compiledAs(PayloadParser.class, TreeType.AvroGeneric.INSTANCE);
        Result<Object> result = parser.parse(ByteBuffer.wrap(bytes), ParseOptions.DEFAULT);
        assertThat(problemsOf(result)).hasSize(1);
    }

    // --- exit gate: the bomb and the depth cap -----------------------------------------------------

    @Test
    void attackerDeclaredOverBudgetPayloadTerminatesInBoundedProblemsWithoutProportionalAllocation() {
        // a 5-byte payload declaring 60,000,000 zero-byte nulls would pre-size a 60M Object array in a naive reader
        PayloadParser<Object> parser = parserFor(74, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(60_000_000L);
        assertThat(bomb.length).isLessThan(16);

        // the default bound (1,000,000) rejects it
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(bomb), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
        assertThat(problems.get(0).message()).isEqualTo("payload failed to decode");

        // an explicit low bound rejects it too — the plugin-level knob a caller tightens
        ParseOptions tightened = new ParseOptions(1, Map.of("avro.maxDeclaredItems", 1000L));
        assertThat(problemsOf(parser.parse(ByteBuffer.wrap(bomb), tightened))).hasSize(1);

        // a bound just under the declaration still rejects it; just over lets it through (small bomb, real work)
        byte[] smallBomb = avroArrayOfNulls(1500L);
        assertThat(problemsOf(parser.parse(ByteBuffer.wrap(smallBomb),
                new ParseOptions(1, Map.of("avro.maxDeclaredItems", 1499L))))).hasSize(1);
        assertThat(parser.parse(ByteBuffer.wrap(smallBomb),
                new ParseOptions(1, Map.of("avro.maxDeclaredItems", 1500L)))).isInstanceOf(Result.Value.class);

        // zero disables the bound — the walk itself still allocates nothing
        assertThat(parser.parse(ByteBuffer.wrap(smallBomb),
                new ParseOptions(1, Map.of("avro.maxDeclaredItems", 0L)))).isInstanceOf(Result.Value.class);
    }

    @Test
    void nestingPastMaxDepthIsRejectedTheSameWay() {
        // NB: Avro's schema *parser* nests to at most 1000 (Jackson's constraint), so a schema this deep can
        // only arrive through a compiler producing it programmatically — construct it directly. MAX_AVRO_DEPTH
        // is the second fence for schemas produced that way.
        Schema inner = Schema.create(Schema.Type.INT);
        for (int i = 0; i < 1100; i++) {
            inner = Schema.createArray(inner);
        }
        Schema record = Schema.createRecord("R", null, "test", false);
        record.setFields(List.of(new Schema.Field("f", inner, null, null)));
        AvroSchemaParser parser = new AvroSchemaParser(record);

        // each array level declares a one-element block (zig-zag 1 = 0x02); the depth cap trips first
        byte[] payload = new byte[2000];
        Arrays.fill(payload, (byte) 0x02);
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(payload), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
        assertThat(problems.get(0).message()).isEqualTo("payload failed to decode");
    }

    // --- exit gate: trailing garbage and decode failures ---------------------------------------------

    @Test
    void trailingBytesAfterTheDatumFailAsTrailingGarbage() {
        PayloadParser<Object> parser = parserFor(76, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withGarbage = new byte[bytes.length + 2];
        System.arraycopy(bytes, 0, withGarbage, 0, bytes.length);
        withGarbage[bytes.length] = 0x01;
        withGarbage[bytes.length + 1] = 0x02;

        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(withGarbage), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("trailing-garbage");
        assertThat(problems.get(0).locator()).isEqualTo("/");
        assertThat(problems.get(0).message()).isEqualTo("2 trailing byte(s)");
    }

    @Test
    void truncatedDatumFailsAsDecode() {
        PayloadParser<Object> parser = parserFor(77, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] truncated = Arrays.copyOf(bytes, bytes.length - 1);
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(truncated), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
        assertThat(problems.get(0).message()).isEqualTo("payload failed to decode");
    }

    @Test
    void enumOrdinalOutOfRangeFailsAsDecodeWithoutDecoderText() {
        String enumSchema = "{\"type\":\"record\",\"name\":\"R\",\"fields\":["
                + "{\"name\":\"k\",\"type\":{\"type\":\"enum\",\"name\":\"Suit\",\"symbols\":[\"CLUBS\",\"SPADES\"]}}]}";
        PayloadParser<Object> parser = parserFor(78, enumSchema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            encoder.writeEnum(2); // one past the last symbol
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(out.toByteArray()), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
        assertThat(problems.get(0).message()).isEqualTo("payload failed to decode");
    }

    @Test
    void unionIndexOutOfRangeFailsAsDecodeWithoutDecoderText() {
        String unionSchema = "[\"null\",\"int\"]";
        PayloadParser<Object> parser = parserFor(79, unionSchema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            encoder.writeIndex(5); // one past the last branch
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(out.toByteArray()), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
        assertThat(problems.get(0).message()).isEqualTo("payload failed to decode");
    }

    @Test
    void emptyBufferFailsToConform() {
        PayloadParser<Object> parser = parserFor(80, AVRO_WIDGET);
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(new byte[0]), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
    }

    // --- the pre-flight walk toggle ---------------------------------------------------------------------

    @Test
    void preFlightWalkIsOnByDefault() {
        // no format limits declared at all: a 2,000,000-null bomb exceeds the default bound of 1,000,000
        PayloadParser<Object> parser = parserFor(81, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(2_000_000L);
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(bomb), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
    }

    @Test
    void preFlightWalkExplicitlyOneMeansOn() {
        PayloadParser<Object> parser = parserFor(82, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(2_000_000L);
        ParseOptions explicit = new ParseOptions(1, Map.of("avro.preFlightWalk", 1L));
        assertThat(problemsOf(parser.parse(ByteBuffer.wrap(bomb), explicit))).hasSize(1);
    }

    @Test
    void preFlightWalkZeroTurnsTheWalkOffAndTheBudgetGuaranteeIsLost() {
        // trusted, profiled deployments only: the reader then materialises what was declared
        PayloadParser<Object> parser = parserFor(83, AVRO_NULL_ITEMS);
        byte[] bomb = avroArrayOfNulls(2_000_000L);
        ParseOptions walkOff = new ParseOptions(1, Map.of("avro.preFlightWalk", 0L));
        assertThat(parser.parse(ByteBuffer.wrap(bomb), walkOff)).isInstanceOf(Result.Value.class);
    }

    @Test
    void trailingBytesAreRejectedWithTheWalkOffToo() {
        PayloadParser<Object> parser = parserFor(84, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withGarbage = new byte[bytes.length + 2];
        System.arraycopy(bytes, 0, withGarbage, 0, bytes.length);
        ParseOptions walkOff = new ParseOptions(1, Map.of("avro.preFlightWalk", 0L));
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(withGarbage), walkOff));
        assertThat(problems.get(0).code()).isEqualTo("trailing-garbage");
        assertThat(problems.get(0).message()).isEqualTo("2 trailing byte(s)");
    }

    @Test
    void maxDeclaredItemsZeroDisablesTheBoundButNotTheWalk() {
        PayloadParser<Object> parser = parserFor(85, AVRO_NULL_ITEMS);
        // over the no-items bomb but with the bound disabled; walk still runs (no proportionality needed for null)
        byte[] bomb = avroArrayOfNulls(2_000_000L);
        ParseOptions disabled = new ParseOptions(1, Map.of("avro.maxDeclaredItems", 0L));
        assertThat(parser.parse(ByteBuffer.wrap(bomb), disabled)).isInstanceOf(Result.Value.class);
    }

    // --- contract ------------------------------------------------------------------------------

    @Test
    void nullSchemaFailsClosedStatically() {
        // a bare "null"-typed schema parses zero bytes to a null datum, which Result.Value cannot carry;
        // the degenerate case is a static decode problem, never an exception across the parse boundary
        PayloadParser<Object> parser = parserFor(86, "\"null\"");
        List<ValidationProblem> problems = problemsOf(parser.parse(ByteBuffer.wrap(new byte[0]), ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("decode");
    }

    @Test
    void neverProducesClear() {
        PayloadParser<Object> parser = parserFor(87, AVRO_WIDGET);
        for (byte[] payload : List.of(encodeAvro(AVRO_WIDGET, "a", 7), new byte[0], new byte[]{ 0x7f, 0x7f })) {
            assertThat(parser.parse(ByteBuffer.wrap(payload), ParseOptions.DEFAULT))
                    .isNotInstanceOf(Result.Clear.class);
        }
    }

    @Test
    void bufferPositionIsRespected() {
        PayloadParser<Object> parser = parserFor(88, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withPadding = new byte[bytes.length + 4];
        System.arraycopy(bytes, 0, withPadding, 2, bytes.length);
        ByteBuffer buffer = ByteBuffer.wrap(withPadding, 2, bytes.length);
        assertThat(parser.parse(buffer, ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
    }

    @Test
    void nullArgumentsAreRejected() {
        PayloadParser<Object> parser = parserFor(89, AVRO_WIDGET);
        assertThatThrownBy(() -> parser.parse(null, ParseOptions.DEFAULT)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> parser.parse(ByteBuffer.wrap(new byte[0]), null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void theWalkAbortsAtTheFirstFailureSoProblemsAreBoundedByConstruction() {
        PayloadParser<Object> parser = parserFor(90, AVRO_WIDGET);
        byte[] bytes = encodeAvro(AVRO_WIDGET, "a", 7);
        byte[] withGarbage = new byte[bytes.length + 64];
        System.arraycopy(bytes, 0, withGarbage, 0, bytes.length);
        Result<Object> result = parser.parse(ByteBuffer.wrap(withGarbage), new ParseOptions(5, Map.of()));
        List<ValidationProblem> problems = problemsOf(result);
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("trailing-garbage");
    }

    // --- tree-typed conformance (validate) ----------------------------------------------------------

    private static AvroSchemaParser artifactFor(int id, String schemaText) {
        return avroEntry(id, schemaText).compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE);
    }

    private static GenericData.Record widget(String schemaText, Object a, Object b) {
        Schema schema = new Schema.Parser().parse(schemaText);
        GenericData.Record record = new GenericData.Record(schema);
        if (a != null || schemaText.contains("\"a\"")) {
            record.put("a", a);
        }
        if (b != null || schemaText.contains("\"b\"")) {
            record.put("b", b);
        }
        return record;
    }

    @Test
    void validateReturnsTheDatumUntouchedWhenItConforms() {
        AvroSchemaParser artifact = artifactFor(101, AVRO_WIDGET);
        GenericData.Record datum = widget(AVRO_WIDGET, 7, null);
        Result<Object> result = artifact.validate(datum, ParseOptions.DEFAULT);
        assertThat(result).isInstanceOf(Result.Value.class);
        assertThat(((Result.Value<Object>) result).root()).isSameAs(datum);
    }

    @Test
    void validateRejectsAFieldOfTheWrongTypeWithAStaticProblem() {
        AvroSchemaParser artifact = artifactFor(102, AVRO_WIDGET);
        GenericData.Record datum = widget(AVRO_WIDGET, "seven", null);
        List<ValidationProblem> problems = problemsOf(artifact.validate(datum, ParseOptions.DEFAULT));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("type");
        assertThat(problems.get(0).locator()).isEqualTo("/");
        assertThat(problems.get(0).message()).isEqualTo("violates 'type'");
        assertThat(problems.get(0).message()).doesNotContain("seven");
    }

    @Test
    void validateRejectsAnOutOfRangeOrFractionalInt() {
        AvroSchemaParser artifact = artifactFor(103, AVRO_WIDGET);
        for (Object defective : List.of(2147483648L, 2.5d, new BigInteger("1099511627776"), Float.NaN)) {
            List<ValidationProblem> problems = problemsOf(
                    artifact.validate(widget(AVRO_WIDGET, defective, null), ParseOptions.DEFAULT));
            assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
        }
    }

    @Test
    void validateRejectsABytesFieldCarryingAByteArray() {
        String schema = "{\"type\":\"record\",\"name\":\"B\",\"fields\":[{\"name\":\"b\",\"type\":\"bytes\"}]}";
        AvroSchemaParser artifact = artifactFor(104, schema);
        GenericData.Record datum = new GenericData.Record(new Schema.Parser().parse(schema));
        datum.put("b", new byte[]{ 1, 2, 3 });
        List<ValidationProblem> problems = problemsOf(artifact.validate(datum, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
    }

    @Test
    void validateRejectsAFixedOfTheWrongSize() {
        String schema = "{\"type\":\"fixed\",\"name\":\"Digest\",\"size\":4}";
        AvroSchemaParser artifact = artifactFor(105, schema);
        Schema fixedSchema = new Schema.Parser().parse(schema);
        assertThat(artifact.validate(new GenericData.Fixed(fixedSchema, new byte[]{ 1, 2, 3 }), ParseOptions.DEFAULT))
                .isInstanceOf(Result.Problems.class);
        assertThat(artifact.validate(new GenericData.Fixed(fixedSchema, new byte[]{ 1, 2, 3, 4 }), ParseOptions.DEFAULT))
                .isInstanceOf(Result.Value.class);
    }

    @Test
    void validateRejectsAnEnumSymbolOutsideTheSchema() {
        String schema = "{\"type\":\"enum\",\"name\":\"Shade\",\"symbols\":[\"RED\",\"BLUE\"]}";
        AvroSchemaParser artifact = artifactFor(106, schema);
        Schema enumSchema = new Schema.Parser().parse(schema);
        List<ValidationProblem> problems = problemsOf(
                artifact.validate(new GenericData.EnumSymbol(enumSchema, "GREEN"), ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("enum");
        assertThat(artifact.validate(new GenericData.EnumSymbol(enumSchema, "RED"), ParseOptions.DEFAULT))
                .isInstanceOf(Result.Value.class);
    }

    @Test
    void validateResolvesUnionsAsTheWriterDoes() {
        String schema = "[\"null\",\"int\"]";
        AvroSchemaParser artifact = artifactFor(107, schema);
        assertThat(artifact.validate(7, ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
        assertThat(artifact.validate(null, ParseOptions.DEFAULT)).isInstanceOf(Result.Problems.class); // a null root is never conformant
        assertThat(artifact.validate("seven", ParseOptions.DEFAULT)).isInstanceOf(Result.Problems.class);
        List<ValidationProblem> problems = problemsOf(artifact.validate("seven", ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("union");
    }

    @Test
    void validateResolvesNamedUnionBranchesByFullname() {
        String schema = "[\"null\",{\"type\":\"record\",\"name\":\"Inner\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}]";
        AvroSchemaParser artifact = artifactFor(108, schema);
        Schema inner = new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"Inner\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}");
        Schema other = new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"Outer\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}");
        GenericData.Record innerDatum = new GenericData.Record(inner);
        innerDatum.put("a", 7);
        GenericData.Record otherDatum = new GenericData.Record(other);
        otherDatum.put("a", 7);
        assertThat(artifact.validate(innerDatum, ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
        List<ValidationProblem> problems = problemsOf(artifact.validate(otherDatum, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("union");
    }

    @Test
    void validateHonoursMaxProblemsAndEncounterOrder() {
        AvroSchemaParser artifact = artifactFor(109, AVRO_WIDGET_AB);
        GenericData.Record twoDefects = new GenericData.Record(new Schema.Parser().parse(AVRO_WIDGET_AB));
        twoDefects.put("a", "not-an-int");
        twoDefects.put("b", 42); // an int where a string belongs
        assertThat(problemsOf(artifact.validate(twoDefects, new ParseOptions(1, Map.of())))).hasSize(1);
        assertThat(problemsOf(artifact.validate(twoDefects, new ParseOptions(10, Map.of())))).hasSize(2);
    }

    @Test
    void validateNeverThrowsOnAGarbageDatum() {
        AvroSchemaParser artifact = artifactFor(110, AVRO_WIDGET);
        assertThat(artifact.validate(new Object(), ParseOptions.DEFAULT)).isInstanceOf(Result.Problems.class);
        assertThat(artifact.validate(Boolean.TRUE, ParseOptions.DEFAULT)).isInstanceOf(Result.Problems.class);
    }

    @Test
    void validateNullDatumFailsClosed() {
        AvroSchemaParser artifact = artifactFor(111, "\"null\"");
        List<ValidationProblem> problems = problemsOf(artifact.validate(null, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
    }

    @Test
    void validateCapsNestingDepthClosed() {
        String schema = "{\"type\":\"record\",\"name\":\"N\",\"fields\":[{\"name\":\"next\",\"type\":[\"null\",\"N\"]}]}";
        AvroSchemaParser artifact = artifactFor(112, schema);
        Schema recursive = new Schema.Parser().parse(schema);
        GenericData.Record datum = null;
        for (int i = 0; i < 1200; i++) {
            GenericData.Record level = new GenericData.Record(recursive);
            level.put("next", datum);
            datum = level;
        }
        List<ValidationProblem> problems = problemsOf(artifact.validate(datum, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).contains("type");
    }

    @Test
    void validateDoesNotConsultFormatLimits() {
        // the datum is already materialised; declared-repetition bounds bind the byte path only
        AvroSchemaParser artifact = artifactFor(113, AVRO_NULL_ITEMS);
        Schema schema = new Schema.Parser().parse(AVRO_NULL_ITEMS);
        GenericData.Record datum = new GenericData.Record(schema);
        datum.put("items", Collections.nCopies(2_000_000, null));
        assertThat(artifact.validate(datum, ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
        assertThat(artifact.validate(datum, new ParseOptions(1, Map.of("avro.maxDeclaredItems", 1L, "avro.preFlightWalk", 1L))))
                .isInstanceOf(Result.Value.class);
    }

    @Test
    void validateAcceptsAMapWithAValueDatumConformingToTheValueSchema() {
        String schema = "{\"type\":\"map\",\"values\":\"int\"}";
        AvroSchemaParser artifact = artifactFor(114, schema);
        assertThat(artifact.validate(Map.of("k", 1, "j", 2), ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
        List<ValidationProblem> problems = problemsOf(artifact.validate(Map.of("k", "oops"), ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
    }

    @Test
    void validateRejectsAMapWithANullKey() {
        String schema = "{\"type\":\"map\",\"values\":\"int\"}";
        AvroSchemaParser artifact = artifactFor(115, schema);
        Map<String, Object> map = new HashMap<>();
        map.put(null, 1);
        List<ValidationProblem> problems = problemsOf(artifact.validate(map, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
    }

    @Test
    void validateRejectsAMissingRequiredField() {
        AvroSchemaParser artifact = artifactFor(116, AVRO_WIDGET_AB);
        Schema schema = new Schema.Parser().parse(AVRO_WIDGET_AB);
        GenericData.Record datum = new GenericData.Record(schema);
        datum.put("a", 7); // b is required — an absent field decodes as null
        List<ValidationProblem> problems = problemsOf(artifact.validate(datum, ParseOptions.DEFAULT));
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("type");
    }
}
