/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The coercion matrix, directly against the engine: every position type × the replacement kinds, plus the
 * union declaration-order rule, the subtree replacement, and the failure direction (a replacement that cannot
 * coerce is a {@link RedactionCoercion.CoercionException} naming the expected type — never a value).
 */
class RedactionCoercionTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String SCHEMA = """
            {"type":"record","name":"Full","fields":[
              {"name":"s","type":"string"},
              {"name":"i","type":"int"},
              {"name":"l","type":"long"},
              {"name":"f","type":"float"},
              {"name":"d","type":"double"},
              {"name":"b","type":"boolean"},
              {"name":"e","type":{"type":"enum","name":"Colors","symbols":["RED","GREEN"]}},
              {"name":"raw","type":"bytes"},
              {"name":"fxd","type":{"type":"fixed","name":"Four","size":4}},
              {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
              {"name":"decFixed","type":{"type":"fixed","name":"Money","size":6,"logicalType":"decimal","precision":9,"scale":4}},
              {"name":"opt","type":["null","string"],"default":null},
              {"name":"optInt","type":["int","null"],"default":null},
              {"name":"unionFirstLong","type":["long","int"],"default":0},
              {"name":"items","type":{"type":"array","items":"int"}},
              {"name":"maybeItems","type":{"type":"array","items":["null","int"]}},
              {"name":"attrs","type":{"type":"map","values":"string"}},
              {"name":"meta","type":{"type":"record","name":"Meta","fields":[
                {"name":"owner","type":"string"},
                {"name":"level","type":"int"}
              ]}},
              {"name":"stamp","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"day","type":{"type":"int","logicalType":"date"}}
            ]}""";

    private static final Schema PARSED = new Schema.Parser().parse(SCHEMA);

    private static Schema field(String name) {
        return PARSED.getField(name).schema();
    }

    private static RedactionCoercion.Source json(String literal) {
        try {
            return new RedactionCoercion.Source.Json(MAPPER.readTree(literal));
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static RedactionCoercion.Source base64(String... bytesInHex) {
        byte[] out = new byte[bytesInHex.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(bytesInHex[i], 16);
        }
        return new RedactionCoercion.Source.Bytes(out);
    }

    private static Object coerce(RedactionCoercion.Source source, String field) {
        return RedactionCoercion.coerce(source, field(field));
    }

    private static void assertFails(RedactionCoercion.Source source, String field) {
        Assertions.assertThatThrownBy(() -> RedactionCoercion.coerce(source, field(field)))
                .isInstanceOf(RedactionCoercion.CoercionException.class);
    }

    @Nested
    class Integers {

        @Test
        void integerCoercesToIntInRange() {
            Assertions.assertThat(coerce(json("5"), "i")).isEqualTo(5);
            Assertions.assertThat(coerce(json("2147483647"), "i")).isEqualTo(2147483647);
            Assertions.assertThat(coerce(json("-2147483648"), "i")).isEqualTo(-2147483648);
        }

        @Test
        void integerBeyondIntRangeCoercesToLongAndFailsInt() {
            Assertions.assertThat(coerce(json("2147483648"), "l")).isEqualTo(2147483648L);
            Assertions.assertThat(coerce(json("9223372036854775807"), "l"))
                    .isEqualTo(9223372036854775807L);
            assertFails(json("2147483648"), "i");
        }

        @Test
        void integerBeyondLongFailsBoth() {
            assertFails(json("9223372036854775808"), "l");
            assertFails(json("9223372036854775808"), "i");
        }

        @Test
        void fractionalNumberNeverNarrowsToIntOrLong() {
            assertFails(json("5.0"), "i"); // not an integral node, even though the value is whole
            assertFails(json("5.5"), "i");
            assertFails(json("5.0"), "l");
            assertFails(json("5.5"), "l");
        }

        @Test
        void stringAndBooleanNeverCoerceToInt() {
            assertFails(json("\"5\""), "i");
            assertFails(json("true"), "i");
        }

        @Test
        void integerCoercesToStampAndDayLogicalTypes() {
            Assertions.assertThat(coerce(json("1735689600000"), "stamp")).isEqualTo(1735689600000L);
            Assertions.assertThat(coerce(json("20454"), "day")).isEqualTo(20454);
        }

        @Test
        void integerCoercesToFloatAndDouble() {
            Assertions.assertThat(coerce(json("3"), "f")).isEqualTo(3.0f);
            Assertions.assertThat(coerce(json("3"), "d")).isEqualTo(3.0d);
        }
    }

    @Nested
    class FloatingPoint {

        @Test
        void numberCoercesToFloatAndDouble() {
            Assertions.assertThat(coerce(json("3.5"), "f")).isEqualTo(3.5f);
            Assertions.assertThat(coerce(json("3.5"), "d")).isEqualTo(3.5d);
            Assertions.assertThat(coerce(json("-0.25"), "f")).isEqualTo(-0.25f);
        }

        @Test
        void finiteSourceNarrowingToNonFiniteFloatFails() {
            // 3.5e38 is a finite double; (float) 3.5e38 is Infinity (float max is ~3.4028e38) — refused
            assertFails(json("3.5e38"), "f");
            Assertions.assertThat(coerce(json("3.5e38"), "d")).isEqualTo(3.5e38d);
        }

        @Test
        void nonNumberFailsFloatAndDouble() {
            assertFails(json("\"3.5\""), "f");
            assertFails(json("true"), "f");
            assertFails(json("\"3.5\""), "d");
        }
    }

    @Nested
    class BooleansAndStrings {

        @Test
        void booleanCoercesOnlyToBoolean() {
            Assertions.assertThat(coerce(json("true"), "b")).isEqualTo(Boolean.TRUE);
            Assertions.assertThat(coerce(json("false"), "b")).isEqualTo(Boolean.FALSE);
            assertFails(json("1"), "b");
            assertFails(json("\"true\""), "b");
        }

        @Test
        void stringCoercesToStringAsUtf8() {
            Object value = coerce(json("\"pan-masked\""), "s");
            Assertions.assertThat(value).isInstanceOf(Utf8.class);
            Assertions.assertThat(value.toString()).isEqualTo("pan-masked");
        }

        @Test
        void nonStringNeverCoercesToString() {
            assertFails(json("5"), "s");
            assertFails(json("true"), "s");
        }

        @Test
        void stringSymbolCoercesToEnumWhenItExists() {
            Object value = coerce(json("\"RED\""), "e");
            Assertions.assertThat(value).isInstanceOf(GenericData.EnumSymbol.class);
            Assertions.assertThat(value.toString()).isEqualTo("RED");
        }

        @Test
        void unknownEnumSymbolFails() {
            assertFails(json("\"BLUE\""), "e");
            assertFails(json("\"red\""), "e"); // symbols are case-sensitive
            assertFails(json("1"), "e");
        }
    }

    @Nested
    class Decimals {

        @Test
        void stringCoercesToDecimalBytes() {
            Object value = coerce(json("\"12.30\""), "dec");
            ByteBuffer buffer = (ByteBuffer) value;
            Assertions.assertThat(new BigDecimal(new java.math.BigInteger(bytes(buffer)), 2))
                    .isEqualByComparingTo("12.30");
        }

        @Test
        void stringCoercesToDecimalFixedLeftPadded() {
            Object value = coerce(json("\"-1.5\""), "decFixed");
            GenericData.Fixed fixed = (GenericData.Fixed) value;
            Assertions.assertThat(fixed.bytes()).hasSize(6);
            // unscaled -15000 in two's complement, sign-extended into 6 bytes
            Assertions.assertThat(fixed.bytes()).isEqualTo(new byte[]{ (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xC5, (byte) 0x68 });
        }

        @Test
        void excessScaleFails() {
            // schema scale is 2 — three fractional digits cannot be represented exactly
            assertFails(json("\"12.345\""), "dec");
        }

        @Test
        void excessPrecisionFails() {
            // schema precision is 9 — ten significant digits cannot be stored
            assertFails(json("\"1234567890.12\""), "dec");
        }

        @Test
        void fewerScaleDigitsAreWidenedExactly() {
            Object value = coerce(json("\"12.3\""), "dec");
            ByteBuffer buffer = (ByteBuffer) value;
            Assertions.assertThat(new BigDecimal(new java.math.BigInteger(bytes(buffer)), 2))
                    .isEqualByComparingTo("12.30");
        }

        @Test
        void largeIntegerLiteralCoercesWhenItFitsTheScale() {
            Object value = coerce(json("\"1000000\""), "dec");
            ByteBuffer buffer = (ByteBuffer) value;
            Assertions.assertThat(new BigDecimal(new java.math.BigInteger(bytes(buffer)), 2))
                    .isEqualByComparingTo("1000000.00");
        }

        @Test
        void nonDecimalStringFailsDecimal() {
            assertFails(json("\"twelve\""), "dec");
            assertFails(json("12.3"), "dec"); // a JSON number, not a string — decimals travel as strings
        }

        private static byte[] bytes(ByteBuffer buffer) {
            byte[] out = new byte[buffer.remaining()];
            buffer.duplicate().get(out);
            return out;
        }
    }

    @Nested
    class BytesAndFixed {

        @Test
        void withBase64CoercesToBytesVerbatim() {
            Object value = coerce(base64("00", "01", "02"), "raw");
            Assertions.assertThat(bytes((ByteBuffer) value)).containsExactly(0x00, 0x01, 0x02);
        }

        @Test
        void withBase64CoercesToFixedWhenSizeMatches() {
            Object value = coerce(base64("DE", "AD", "BE", "EF"), "fxd");
            GenericData.Fixed fixed = (GenericData.Fixed) value;
            Assertions.assertThat(fixed.bytes()).containsExactly((byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF);
        }

        @Test
        void withBase64RejectsFixedSizeMismatch() {
            assertFails(base64("DE", "AD", "BE"), "fxd");
            assertFails(base64("DE", "AD", "BE", "EF", "00"), "fxd");
        }

        @Test
        void withBase64DoesNotCoerceToStringOrEnum() {
            assertFails(base64("61"), "s");
            assertFails(base64("52", "45", "44"), "e");
        }

        @Test
        void withBase64BytesAreVerbatimEvenForDecimalPositions() {
            // a decimal position is raw bytes to withBase64 — the replacement is carried, not interpreted
            Object value = coerce(base64("01", "02"), "dec");
            Assertions.assertThat(bytes((ByteBuffer) value)).containsExactly(0x01, 0x02);
        }

        @Test
        void yamlStringDoesNotCoerceToPlainBytes() {
            assertFails(json("\"aGk=\""), "raw");
            assertFails(json("\"aGk=\""), "fxd");
        }

        private static byte[] bytes(ByteBuffer buffer) {
            byte[] out = new byte[buffer.remaining()];
            buffer.duplicate().get(out);
            return out;
        }
    }

    @Nested
    class NullCoercion {

        @Test
        void jsonNullCoercesIntoNullablePositionsOnly() {
            Assertions.assertThat(coerce(json("null"), "opt")).isNull();
            Assertions.assertThat(coerce(json("null"), "optInt")).isNull();
            assertFails(json("null"), "s");
            assertFails(json("null"), "i");
            assertFails(json("null"), "items");
        }

        @Test
        void nonNullValueCoercesIntoNullablePositionByBranch() {
            Assertions.assertThat(coerce(json("\"x\""), "opt")).isEqualTo(new Utf8("x"));
            Assertions.assertThat(coerce(json("7"), "optInt")).isEqualTo(7);
        }
    }

    @Nested
    class Unions {

        @Test
        void firstDeclarationOrderBranchWins() {
            // [long, int]: the integer literal coerces to long first — declaration order, not most-specific
            Assertions.assertThat(coerce(json("5"), "unionFirstLong")).isEqualTo(5L);
        }

        @Test
        void branchThatDoesNotCoerceIsSkipped() {
            Assertions.assertThat(coerce(json("\"x\""), "opt")).isEqualTo(new Utf8("x"));
        }

        @Test
        void noBranchCoercingIsAFailure() {
            assertFails(json("true"), "opt");
            // "null" is a string, not an int — no branch of [int, null] takes it
            assertFails(json("\"null\""), "optInt");
            // an oversized int fits neither int nor null — fail closed
            assertFails(json("3000000000"), "optInt");
        }

        @Test
        void oversizedIntTakesTheLongBranchInsideUnion() {
            // [long, int]: declaration order tries long first
            Assertions.assertThat(coerce(json("3000000000"), "unionFirstLong")).isEqualTo(3000000000L);
        }
    }

    @Nested
    class Subtrees {

        @Test
        void recordSubtreeCoercesRecursively() {
            Object value = coerce(json("{\"owner\":\"team\",\"level\":3}"), "meta");
            GenericData.Record record = (GenericData.Record) value;
            Assertions.assertThat(record.get("owner")).isEqualTo(new Utf8("team"));
            Assertions.assertThat(record.get("level")).isEqualTo(3);
            Assertions.assertThat(record.getSchema().getFullName()).isEqualTo("Meta");
        }

        @Test
        void recordSubtreeRejectsMissingField() {
            RedactionCoercion.CoercionException error = Assertions.catchThrowableOfType(
                    () -> coerce(json("{\"owner\":\"team\"}"), "meta"), RedactionCoercion.CoercionException.class);
            Assertions.assertThat(error.expected()).contains("level");
        }

        @Test
        void recordSubtreeRejectsExtraField() {
            Assertions.assertThatThrownBy(() -> coerce(json("{\"owner\":\"team\",\"level\":3,\"extra\":1}"), "meta"))
                    .isInstanceOf(RedactionCoercion.CoercionException.class)
                    .hasMessageContaining("extra");
        }

        @Test
        void recordSubtreeRejectsWrongLeafType() {
            Assertions.assertThatThrownBy(() -> coerce(json("{\"owner\":\"team\",\"level\":\"three\"}"), "meta"))
                    .isInstanceOf(RedactionCoercion.CoercionException.class);
        }

        @Test
        void arrayCoercesRecursivelyAndKeepsNullableItems() {
            Object items = coerce(json("[1,2,null,4]"), "maybeItems");
            @SuppressWarnings("unchecked")
            java.util.List<Object> list = (java.util.List<Object>) items;
            Assertions.assertThat(list).containsExactly(1, 2, null, 4);

            Object plain = coerce(json("[]"), "items");
            Assertions.assertThat((java.util.List<Object>) plain).isEmpty();
        }

        @Test
        void arrayRejectsBadElement() {
            assertFails(json("[1,\"x\"]"), "items");
        }

        @Test
        void mapCoercesValuesAndCarriesUtf8Keys() {
            Object value = coerce(json("{\"pan\":\"masked\",\"cvv\":\"000\"}"), "attrs");
            @SuppressWarnings("unchecked")
            Map<Utf8, Object> map = (Map<Utf8, Object>) value;
            Assertions.assertThat(map.get(new Utf8("pan"))).isEqualTo(new Utf8("masked"));
            Assertions.assertThat(map.keySet()).extracting(Utf8::toString).containsExactly("pan", "cvv");
        }

        @Test
        void mapRejectsBadValue() {
            assertFails(json("{\"pan\": 5}"), "attrs");
        }

        @Test
        void wholeDatumRootReplacementUsesTheRootSchema() {
            Schema root = new Schema.Parser().parse(
                    "{\"type\":\"record\",\"name\":\"R\",\"fields\":["
                            + "{\"name\":\"s\",\"type\":\"string\"},"
                            + "{\"name\":\"n\",\"type\":\"int\"}"
                            + "]}");
            Object value = RedactionCoercion.coerce(json("{\"s\":\"x\",\"n\":7}"), root);
            GenericData.Record record = (GenericData.Record) value;
            Assertions.assertThat(record.get("s")).isEqualTo(new Utf8("x"));
            Assertions.assertThat(record.get("n")).isEqualTo(7);
        }
    }

    @Nested
    class FailureShape {

        @Test
        void failureNamesTheExpectedTypeAndNeverTheReplacement() {
            RedactionCoercion.CoercionException error = Assertions.catchThrowableOfType(
                    () -> coerce(json("\"super-secret-value\""), "i"), RedactionCoercion.CoercionException.class);
            Assertions.assertThat(error.expected()).contains("int");
            Assertions.assertThat(error.getMessage()).doesNotContain("super-secret-value");
        }

        @Test
        void unionFailureNamesTheUnion() {
            Assertions.assertThatThrownBy(() -> coerce(json("true"), "opt"))
                    .isInstanceOf(RedactionCoercion.CoercionException.class)
                    .hasMessageContaining("union");
        }

        @Test
        void describeIsBoundedAndValueFree() {
            Assertions.assertThat(RedactionCoercion.describe(field("opt"))).contains("null").contains("string");
            Assertions.assertThat(RedactionCoercion.describe(field("dec"))).isEqualTo("decimal(9,2)");
            Assertions.assertThat(RedactionCoercion.describe(field("decFixed"))).isEqualTo("decimal(9,4)");
            Assertions.assertThat(RedactionCoercion.describe(field("fxd"))).isEqualTo("fixed(4)");
            Assertions.assertThat(RedactionCoercion.describe(field("e"))).isEqualTo("enum Colors");
        }

        @Test
        void deeplyNestedLiteralBeyondTheCapFails() {
            JsonNode deepest = MAPPER.getNodeFactory().numberNode(1);
            for (int i = 0; i < 1100; i++) {
                deepest = MAPPER.getNodeFactory().arrayNode().add(deepest);
            }
            JsonNode deep = deepest;
            Schema leaf = new Schema.Parser().parse("\"int\"");
            Schema built = leaf;
            for (int i = 0; i < 1100; i++) {
                built = Schema.createArray(built);
            }
            Schema arraySchema = built;
            Assertions.assertThatThrownBy(() -> RedactionCoercion.coerce(new RedactionCoercion.Source.Json(deep), arraySchema))
                    .isInstanceOf(RedactionCoercion.CoercionException.class)
                    .hasMessageContaining("1024");
        }
    }

    @Nested
    class RatingOrdering {

        @Test
        void integerLiteralIntoUnionIntFirstResolvesToIntBranch() {
            // [int, null]: an integer literal must take the int branch, not the null branch
            Assertions.assertThat(coerce(json("42"), "optInt")).isEqualTo(42);
        }
    }
}
