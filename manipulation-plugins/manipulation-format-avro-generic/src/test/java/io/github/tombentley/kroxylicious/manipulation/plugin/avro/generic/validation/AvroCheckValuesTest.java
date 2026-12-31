/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;

import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;
import io.github.tombentley.kroxylicious.manipulation.validation.check.PositionSignature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conversion matrix, exhaustively: every Avro position kind and logical type, every union branch, fixed
 * size, declaration order, and the strict/lenient UTF-8 asymmetry between matched positions and the
 * {@code this} document.
 */
class AvroCheckValuesTest {

    private static final Schema ROOT = new Schema.Parser().parse("""
            {"type":"record","name":"Matrix","fields":[
              {"name":"s","type":"string"},
              {"name":"e","type":{"type":"enum","name":"Colors","symbols":["RED","GREEN"]}},
              {"name":"i","type":"int"},
              {"name":"l","type":"long"},
              {"name":"f","type":"float"},
              {"name":"d","type":"double"},
              {"name":"b","type":"boolean"},
              {"name":"bytes","type":"bytes"},
              {"name":"fix","type":{"type":"fixed","name":"Pan","size":8}},
              {"name":"day","type":{"type":"int","logicalType":"date"}},
              {"name":"when","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"whenUs","type":{"type":"long","logicalType":"timestamp-micros"}},
              {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
              {"name":"tus","type":{"type":"long","logicalType":"time-micros"}},
              {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
              {"name":"neg","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
              {"name":"opt","type":["null","string"],"default":null},
              {"name":"nested","type":{"type":"record","name":"Inner","fields":[
                {"name":"z","type":"int"},
                {"name":"y","type":"int"}]}},
              {"name":"items","type":{"type":"array","items":"int"}},
              {"name":"attrs","type":{"type":"map","values":"string"}}
            ]}""");

    private static final Schema ENUM = ROOT.getField("e").schema();
    private static final Schema BYTES = ROOT.getField("bytes").schema();
    private static final Schema FIXED = ROOT.getField("fix").schema();
    private static final Schema DECIMAL = ROOT.getField("price").schema();
    private static final Schema NULLABLE_STRING = ROOT.getField("opt").schema();

    private static GenericRecord matrix() {
        GenericRecord record = new GenericData.Record(ROOT);
        record.put("s", new Utf8("hello"));
        record.put("e", new org.apache.avro.generic.GenericData.EnumSymbol(ENUM, "GREEN"));
        record.put("i", 42);
        record.put("l", 4_000_000_000L);
        record.put("f", 1.5f);
        record.put("d", 2.25d);
        record.put("b", Boolean.TRUE);
        record.put("bytes", ByteBuffer.wrap(new byte[]{ 1, 2, 3, 4 }));
        byte[] fixed = { 10, 20, 30, 40, 50, 60, 70, 80 };
        record.put("fix", new org.apache.avro.generic.GenericData.Fixed(FIXED, fixed));
        record.put("day", 20454);
        record.put("when", 1735689600123L);
        record.put("whenUs", 1735689600123456L);
        record.put("tm", 3723000);
        record.put("tus", 3723456789L);
        record.put("price", ByteBuffer.wrap(BigInteger.valueOf(12345).toByteArray()));
        record.put("neg", ByteBuffer.wrap(BigInteger.valueOf(-98765).toByteArray()));
        record.put("opt", new Utf8("optional"));
        GenericRecord inner = new GenericData.Record(ROOT.getField("nested").schema());
        inner.put("z", 3);
        inner.put("y", 4);
        record.put("nested", inner);
        record.put("items", List.of(7, 8, 9));
        Map<String, Object> attrs = new java.util.LinkedHashMap<>();
        attrs.put("one", "1");
        attrs.put("two", "2");
        record.put("attrs", attrs);
        return record;
    }

    private static CheckValue convert(
                                      String field, Object value) {
        return AvroCheckValues.convert(ROOT.getField(field).schema(), value);
    }

    @Test
    void stringsEnumsAndScalarsConvert() {
        assertThat(convert("s", new Utf8("hello"))).isEqualTo(new CheckValue.String("hello"));
        assertThat(convert("e", new org.apache.avro.generic.GenericData.EnumSymbol(ENUM, "GREEN")))
                .isEqualTo(new CheckValue.String("GREEN"));
        assertThat(convert("i", 42)).isEqualTo(new CheckValue.Int(42));
        assertThat(convert("l", 4_000_000_000L)).isEqualTo(new CheckValue.Int(4_000_000_000L));
        assertThat(convert("f", 1.5f)).isEqualTo(new CheckValue.Double(1.5d));
        assertThat(convert("d", 2.25d)).isEqualTo(new CheckValue.Double(2.25d));
        assertThat(convert("b", Boolean.TRUE)).isEqualTo(new CheckValue.Bool(true));
        assertThat(convert("bytes", ByteBuffer.wrap(new byte[]{ 1, 2, 3, 4 }))).isEqualTo(
                new CheckValue.Bytes(ByteString.copyFrom(new byte[]{ 1, 2, 3, 4 })));
    }

    @Test
    void fixedConvertsToBytesWithSchemaSizedClone() {
        byte[] fixed = { 10, 20, 30, 40, 50, 60, 70, 80 };
        CheckValue value = convert("fix",
                new org.apache.avro.generic.GenericData.Fixed(FIXED, fixed));
        assertThat(value).isEqualTo(new CheckValue.Bytes(
                ByteString.copyFrom(fixed)));
    }

    @Test
    void timestampNanosConvertExactlyEvenPreEpoch() {
        Schema nanos = new Schema.Parser().parse("{\"type\":\"long\",\"logicalType\":\"timestamp-nanos\"}");
        assertThat(AvroCheckValues.convert(nanos, 1735689600123456789L))
                .isEqualTo(new CheckValue.Timestamp(
                        Instant.ofEpochSecond(1735689600L, 123_456_789L)));
        assertThat(AvroCheckValues.convert(nanos, -1500L))
                .isEqualTo(new CheckValue.Timestamp(
                        Instant.ofEpochSecond(-1L, 999_998_500L)));
        assertThat(AvroCheckValues.signatureOf(nanos)).isEqualTo(PositionSignature.TIMESTAMP);
    }

    @Test
    void localTimestampsAreRawIntsNeverGuesses() {
        // no zone, no UTC assumption — the raw int64 is the honest representation; CEL has no local time
        Schema local = new Schema.Parser().parse("{\"type\":\"long\",\"logicalType\":\"local-timestamp-micros\"}");
        assertThat(AvroCheckValues.convert(local, 3723456789L))
                .isEqualTo(new CheckValue.Int(3723456789L));
        assertThat(AvroCheckValues.signatureOf(local)).isEqualTo(PositionSignature.INT);
    }

    @Test
    void logicalTypesConvertExactly() {
        assertThat(convert("day", 20454))
                .isEqualTo(new CheckValue.Date(
                        LocalDate.ofEpochDay(20454)));
        assertThat(convert("when", 1735689600123L))
                .isEqualTo(new CheckValue.Timestamp(
                        Instant.ofEpochMilli(1735689600123L)));
        assertThat(convert("whenUs", 1735689600123456L))
                .isEqualTo(new CheckValue.Timestamp(
                        Instant.ofEpochSecond(1735689600L, 123_456_000L)));
        // negative micros round exactly, pre-epoch
        assertThat(convert("whenUs", -1500L))
                .isEqualTo(new CheckValue.Timestamp(
                        Instant.ofEpochSecond(-1L, 998_500_000L)));
        assertThat(convert("tm", 3723000))
                .isEqualTo(new CheckValue.Int(3723000));
        assertThat(convert("tus", 3723456789L))
                .isEqualTo(new CheckValue.Int(3723456789L));
    }

    @Test
    void decimalsConvertExactlyWithSchemaScale() {
        assertThat(convert("price", ByteBuffer.wrap(BigInteger.valueOf(12345).toByteArray())))
                .isEqualTo(new CheckValue.Decimal(
                        new BigDecimal("123.45")));
        assertThat(convert("neg", ByteBuffer.wrap(BigInteger.valueOf(-98765).toByteArray())))
                .isEqualTo(new CheckValue.Decimal(
                        new BigDecimal("-987.65")));
        // a zero-precision integer scaled still carries the schema scale
        assertThat(convert("price", ByteBuffer.wrap(BigInteger.ZERO.toByteArray())))
                .isEqualTo(new CheckValue.Decimal(
                        new BigDecimal("0.00")));
    }

    @Test
    void unionsConvertByBranch() {
        assertThat(convert("opt", new Utf8("optional")))
                .isEqualTo(new CheckValue.String("optional"));
        assertThat(convert("opt", null))
                .isEqualTo(CheckValue.Null.INSTANCE);
    }

    @Test
    void nullAtANonNullablePositionFails() {
        assertThatThrownBy(() -> convert("s", null))
                .isInstanceOf(AvroCheckValues.ConversionException.class)
                .extracting(ex -> ((AvroCheckValues.ConversionException) ex).positionType())
                .isEqualTo("string");
    }

    @Test
    void recordsConvertInDeclarationOrderRecursively() {
        CheckValue converted = AvroCheckValues.convertDocument(ROOT, matrix());
        assertThat(converted).isInstanceOf(CheckValue.Map.class);
        CheckValue.Map map = (CheckValue.Map) converted;
        assertThat(map.entries().keySet()).containsExactly(
                "s", "e", "i", "l", "f", "d", "b", "bytes", "fix", "day", "when", "whenUs", "tm", "tus",
                "price", "neg", "opt", "nested", "items", "attrs");
        CheckValue.Map nested = (CheckValue.Map) map.entries().get("nested");
        assertThat(nested.entries().keySet()).containsExactly("z", "y");
        assertThat((CheckValue.Int) nested.entries().get("z"))
                .isEqualTo(new CheckValue.Int(3));
        CheckValue.List items = (CheckValue.List) map.entries().get("items");
        assertThat(items.items()).containsExactly(
                new CheckValue.Int(7),
                new CheckValue.Int(8),
                new CheckValue.Int(9));
        CheckValue.Map attrs = (CheckValue.Map) map.entries().get("attrs");
        assertThat(attrs.entries()).containsExactly(
                Map.entry("one", new CheckValue.String("1")),
                Map.entry("two", new CheckValue.String("2")));
    }

    @Test
    void unionBranchesConvertInsideDocuments() {
        GenericRecord record = matrix();
        record.put("opt", null);
        CheckValue.Map map = (CheckValue.Map) AvroCheckValues.convertDocument(ROOT, record);
        assertThat(map.entries().get("opt"))
                .isEqualTo(CheckValue.Null.INSTANCE);
    }

    @Test
    void invalidUtf8AtAMatchedPositionFailsNamingTypeAndLocatorOnly() {
        byte[] invalid = { 0x61, (byte) 0xC0, 0x28 }; // 'a', overlong leading byte, stray continuation
        Utf8 utf8 = new Utf8();
        utf8.setByteLength(invalid.length);
        System.arraycopy(invalid, 0, utf8.getBytes(), 0, invalid.length);

        assertThatThrownBy(() -> convert("s", utf8))
                .isInstanceOf(AvroCheckValues.ConversionException.class)
                .satisfies(ex -> {
                    assertThat(((AvroCheckValues.ConversionException) ex).positionType()).isEqualTo("string");
                    // never the bytes, never the value — just type and position
                    assertThat(ex.getMessage()).isEqualTo("position of Avro type 'string' does not decode as UTF-8");
                });
    }

    @Test
    void invalidUtf8InTheDocumentDecodesLeniently() {
        byte[] invalid = { 0x61, (byte) 0xC0, 0x28 };
        Utf8 utf8 = new Utf8();
        utf8.setByteLength(invalid.length);
        System.arraycopy(invalid, 0, utf8.getBytes(), 0, invalid.length);

        GenericRecord record = matrix();
        record.put("s", utf8);

        CheckValue.Map map = (CheckValue.Map) AvroCheckValues.convertDocument(ROOT, record);
        assertThat(map.entries().get("s")).isEqualTo(
                new CheckValue.String("a�("));
    }

    @Test
    void signatureOfMapsTheMatrix() {
        String[] singles = { "s", "e", "i", "l", "f", "d", "b", "bytes", "fix" };
        PositionSignature[] signatures = {
                PositionSignature.STRING,
                PositionSignature.STRING,
                PositionSignature.INT,
                PositionSignature.INT,
                PositionSignature.DOUBLE,
                PositionSignature.DOUBLE,
                PositionSignature.BOOL,
                PositionSignature.BYTES,
                PositionSignature.BYTES,
        };
        for (int i = 0; i < singles.length; i++) {
            assertThat(AvroCheckValues.signatureOf(ROOT.getField(singles[i]).schema())).isEqualTo(signatures[i]);
        }
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("day").schema()))
                .isEqualTo(PositionSignature.DATE);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("when").schema()))
                .isEqualTo(PositionSignature.TIMESTAMP);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("whenUs").schema()))
                .isEqualTo(PositionSignature.TIMESTAMP);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("tm").schema()))
                .isEqualTo(PositionSignature.INT);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("tus").schema()))
                .isEqualTo(PositionSignature.INT);
        assertThat(AvroCheckValues.signatureOf(DECIMAL))
                .isEqualTo(PositionSignature.DECIMAL);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("opt").schema()))
                .isEqualTo(PositionSignature.UNTYPED);
        assertThat(AvroCheckValues.signatureOf(NULLABLE_STRING))
                .isEqualTo(PositionSignature.UNTYPED);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("items").schema()))
                .isEqualTo(PositionSignature.LIST);
        assertThat(AvroCheckValues.signatureOf(ROOT.getField("attrs").schema()))
                .isEqualTo(PositionSignature.MAP);
        assertThat(AvroCheckValues.signatureOf(ROOT))
                .isEqualTo(PositionSignature.MAP);
    }

    @Test
    void branchOfDisjoinsUnionsAndPassesThroughOthers() {
        Schema stringBranch = NULLABLE_STRING.getTypes().get(1);
        assertThat(AvroCheckValues.branchOf(NULLABLE_STRING, new Utf8("x"))).isEqualTo(stringBranch);
        assertThat(AvroCheckValues.branchOf(NULLABLE_STRING, null)).isEqualTo(NULLABLE_STRING.getTypes().get(0));
        assertThat(AvroCheckValues.branchOf(ENUM, null)).isEqualTo(ENUM);
    }
}
