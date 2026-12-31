/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import java.math.BigDecimal;
import java.math.BigInteger;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.POJONode;

import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;

class JsonCheckValuesTest {

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private static JsonNode readTree(String json) throws Exception {
        return MAPPER.readTree(json);
    }

    private static CheckValue convert(String json) throws Exception {
        return JsonCheckValues.convert(readTree(json));
    }

    @Test
    void textNodeConvertsToString() throws Exception {
        Assertions.assertThat(convert("\"hello\"")).isEqualTo(new CheckValue.String("hello"));
    }

    @Test
    void intShortAndByteNodesConvertToInt() throws Exception {
        // the strict codec produces IntNode for 32-bit literals, ShortNode/ByteNode never from JSON text,
        // but the matrix covers them — hand-build them
        Assertions.assertThat(JsonCheckValues.convert(MAPPER.getNodeFactory().numberNode((short) 7)))
                .isEqualTo(new CheckValue.Int(7));
        Assertions.assertThat(JsonCheckValues.convert(MAPPER.getNodeFactory().numberNode((byte) 7)))
                .isEqualTo(new CheckValue.Int(7));
        Assertions.assertThat(convert("123456")).isEqualTo(new CheckValue.Int(123456));
    }

    @Test
    void longNodeConvertsToInt() throws Exception {
        Assertions.assertThat(convert("9223372036854775807")).isEqualTo(new CheckValue.Int(Long.MAX_VALUE));
        Assertions.assertThat(convert("-9223372036854775808")).isEqualTo(new CheckValue.Int(Long.MIN_VALUE));
    }

    @Test
    void bigIntegerWithinInt64ConvertsToInt() throws Exception {
        Assertions.assertThat(convert("123456789012345678")).isEqualTo(new CheckValue.Int(123456789012345678L));
    }

    @Test
    void bigIntegerBeyondInt64PositivelyConvertsToUint() throws Exception {
        Assertions.assertThat(convert("9223372036854775808"))
                .isEqualTo(new CheckValue.Uint(new BigInteger("9223372036854775808")));
        Assertions.assertThat(convert("18446744073709551615"))
                .isEqualTo(new CheckValue.Uint(new BigInteger("18446744073709551615")));
    }

    @Test
    void bigIntegerBeyondUint64FailsConversion() throws Exception {
        var conversion = org.junit.jupiter.api.Assertions.assertThrows(ConversionException.class,
                () -> convert("18446744073709551616"));
        Assertions.assertThat(conversion.nodeClass()).isEqualTo("BigIntegerNode");
    }

    @Test
    void negativeBigIntegerBeyondInt64FailsConversion() throws Exception {
        var conversion = org.junit.jupiter.api.Assertions.assertThrows(ConversionException.class,
                () -> convert("-9223372036854775809"));
        Assertions.assertThat(conversion.nodeClass()).isEqualTo("BigIntegerNode");
    }

    @Test
    void decimalNodeConvertsToExactDecimal() throws Exception {
        // 123456789012345678.90 is beyond double's exact range — the model keeps it exactly
        CheckValue value = convert("123456789012345678.90");
        Assertions.assertThat(value).isInstanceOf(CheckValue.Decimal.class);
        Assertions.assertThat(((CheckValue.Decimal) value).value())
                .isEqualByComparingTo(new BigDecimal("123456789012345678.90"));
    }

    @Test
    void decimalNodeBeyondDoubleRangeParsesAndConvertsExactly() throws Exception {
        // 1e400 is out of double range; the strict codec reads it as DecimalNode and the model keeps it
        CheckValue value = convert("1e400");
        Assertions.assertThat(value).isInstanceOf(CheckValue.Decimal.class);
        Assertions.assertThat(((CheckValue.Decimal) value).value()).isEqualByComparingTo(new BigDecimal("1e400"));
    }

    @Test
    void floatNodeConvertsToDecimal() {
        CheckValue value = JsonCheckValues.convert(MAPPER.getNodeFactory().numberNode(0.5f));
        Assertions.assertThat(value).isInstanceOf(CheckValue.Decimal.class);
        Assertions.assertThat(((CheckValue.Decimal) value).value()).isEqualByComparingTo(new BigDecimal("0.5"));
    }

    @Test
    void doubleNodeConvertsToDouble() {
        CheckValue value = JsonCheckValues.convert(MAPPER.getNodeFactory().numberNode(0.5d));
        Assertions.assertThat(value).isEqualTo(new CheckValue.Double(0.5d));
    }

    @Test
    void booleanNodeConvertsToBool() throws Exception {
        Assertions.assertThat(convert("true")).isEqualTo(new CheckValue.Bool(true));
        Assertions.assertThat(convert("false")).isEqualTo(new CheckValue.Bool(false));
    }

    @Test
    void binaryNodeConvertsToBytes() throws Exception {
        CheckValue value = convert("\"aGVsbG8=\""); // base64
        // the strict codec does not decode base64 strings to BinaryNode — build one by hand
        Assertions.assertThat(value).isEqualTo(new CheckValue.String("aGVsbG8="));
        var binary = MAPPER.getNodeFactory().binaryNode(new byte[]{ 1, 2, 3 });
        var converted = (CheckValue.Bytes) JsonCheckValues.convert(binary);
        Assertions.assertThat(converted.value().toByteArray()).containsExactly(1, 2, 3);
    }

    @Test
    void nullNodeConvertsToNull() throws Exception {
        Assertions.assertThat(convert("null")).isSameAs(CheckValue.Null.INSTANCE);
    }

    @Test
    void objectNodeConvertsToMapInFileOrder() throws Exception {
        CheckValue value = convert("{\"z\": 1, \"a\": 2, \"m\": 3}");
        Assertions.assertThat(value).isInstanceOf(CheckValue.Map.class);
        Assertions.assertThat(((CheckValue.Map) value).entries().keySet())
                .containsExactly("z", "a", "m");
    }

    @Test
    void arrayNodeConvertsToList() throws Exception {
        CheckValue value = convert("[1, \"two\", true, null]");
        Assertions.assertThat(value).isInstanceOf(CheckValue.List.class);
        Assertions.assertThat(((CheckValue.List) value).items())
                .containsExactly(new CheckValue.Int(1), new CheckValue.String("two"),
                        new CheckValue.Bool(true), CheckValue.Null.INSTANCE);
    }

    @Test
    void nestedTreesConvertRecursively() throws Exception {
        CheckValue value = convert("{\"items\": [{\"sku\": \"A\", \"attrs\": {\"color\": \"red\"}}]}");
        Assertions.assertThat(value).isInstanceOf(CheckValue.Map.class);
        var items = (CheckValue.List) ((CheckValue.Map) value).entries().get("items");
        var first = (CheckValue.Map) items.items().get(0);
        Assertions.assertThat(first.entries().get("sku")).isEqualTo(new CheckValue.String("A"));
        var attrs = (CheckValue.Map) first.entries().get("attrs");
        Assertions.assertThat(attrs.entries().get("color")).isEqualTo(new CheckValue.String("red"));
    }

    @Test
    void pojoNodeFailsConversion() {
        var conversion = org.junit.jupiter.api.Assertions.assertThrows(ConversionException.class,
                () -> JsonCheckValues.convert(new POJONode(new Object())));
        Assertions.assertThat(conversion.nodeClass()).isEqualTo("POJONode");
    }

    @Test
    void emptyObjectAndArrayConvert() throws Exception {
        Assertions.assertThat(((CheckValue.Map) convert("{}")).entries()).isEmpty();
        Assertions.assertThat(((CheckValue.List) convert("[]")).items()).isEmpty();
    }

    @Test
    void integerValuedDecimalNodeConvertsToDecimal() throws Exception {
        // e.g. "1e2" — the strict codec reads it as DecimalNode; it stays decimal, not int
        CheckValue value = convert("1e2");
        Assertions.assertThat(value).isInstanceOf(CheckValue.Decimal.class);
        Assertions.assertThat(((CheckValue.Decimal) value).value()).isEqualByComparingTo("100");
    }
}
