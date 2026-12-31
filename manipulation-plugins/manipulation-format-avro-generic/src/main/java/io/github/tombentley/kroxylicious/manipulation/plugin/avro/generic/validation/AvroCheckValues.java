/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

import com.google.protobuf.ByteString;

import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;
import io.github.tombentley.kroxylicious.manipulation.validation.check.PositionSignature;

/**
 * Converts positions of the Avro generic datum tree into the neutral {@link CheckValue} model — the Avro
 * side of the umbrella plan's conversion matrix. Every matched position is converted, lazily, against its
 * position schema; the whole member is converted once, on demand, for the {@code this} binding of the checks.
 * Unselected positions drive no work beyond the tree the parse already materialised.
 *
 * <p>The matrix (Avro position → check value):</p>
 * <ul>
 *   <li>{@code string} ({@code Utf8}) → {@link CheckValue.String}. Matched positions are decoded strictly —
 *       malformed UTF-8 (Avro readers copy the bytes without validating them) is a conversion failure naming
 *       the position's Avro type, never the bytes. The {@code this} document decodes leniently (the JDK
 *       replacement character), because it exists to give expressions context — a check that must not see a
 *       replacement character selects the position.</li>
 *   <li>{@code enum} → {@link CheckValue.String} (the symbol); symbols that are not declared cannot exist
 *       after the artifact's conformance pass.</li>
 *   <li>{@code int}, {@code long} (and logical {@code time-millis}/{@code time-micros}) → {@link CheckValue.Int}
 *       — raw ints, exact in int64.</li>
 *   <li>{@code int} (logical {@code date}) → {@link CheckValue.Date} (epoch-day).</li>
 *   <li>{@code long} (logical {@code timestamp-millis}/{@code timestamp-micros}/{@code timestamp-nanos}) →
 *       {@link CheckValue.Timestamp}; micros/nanos are exact.</li>
 *   <li>{@code float}, {@code double} → {@link CheckValue.Double}; only the up-cast, lossless.</li>
 *   <li>{@code boolean} → {@link CheckValue.Bool}.</li>
 *   <li>{@code bytes}, {@code fixed} → {@link CheckValue.Bytes}; a {@code bytes} carrying the logical
 *       {@code decimal} type → {@link CheckValue.Decimal} (exact in the model; CEL approximates as
 *       double).</li>
 *   <li>{@code null} → {@link CheckValue.Null}.</li>
 *   <li>{@code union} → the branch's conversion, disjoined with {@code GenericData.get().resolveUnion};
 *       {@code position()} is the union's slot schema — branch resolution is this class's job.</li>
 *   <li>{@code record} → {@link CheckValue.Map} in field declaration order.</li>
 *   <li>{@code array} → {@link CheckValue.List}.</li>
 *   <li>{@code map} → {@link CheckValue.Map}; duplicate wire keys are last-wins (the reader's rule — the
 *       datum map cannot carry duplicates, so there is nothing to detect).</li>
 * </ul>
 *
 * <p>Fixed carries no logical type here: a {@code fixed} with a decimal logical type materialises as
 * {@link CheckValue.Bytes}, matching the matrix. Unknown or absent logical types fall back to the raw kind
 * ({@code int}/{@code long} stay raw ints, {@code bytes} stay bytes) — never a guess.</p>
 *
 * <p>Nothing here is silent: a combination the model cannot represent throws {@link ConversionException}
 * naming the Avro position type — never the position's value.</p>
 */
final class AvroCheckValues {

    private AvroCheckValues() {
    }

    /**
     * A position whose value the model cannot represent. Names the Avro position type only — never the
     * bytes and never the value.
     */
    static final class ConversionException extends RuntimeException {

        private final String positionType;

        private ConversionException(String positionType, String detail) {
            super("position of Avro type '" + positionType + "' " + detail);
            this.positionType = positionType;
        }

        /** The Avro position type token, e.g. {@code string} (never payload content). */
        String positionType() {
            return positionType;
        }
    }

    /**
     * Converts a matched position (strict UTF-8) against its position schema.
     *
     * @param schema the position schema (branch schema for unions); must not be null
     * @param value the datum value (may be null for the null branch)
     * @return the check value (never null)
     * @throws ConversionException if the value cannot be represented (invalid UTF-8 in a string position)
     */
    static CheckValue convert(Schema schema, Object value) {
        return convert(schema, value, true);
    }

    /**
     * Converts the whole member for the {@code this} binding (lenient UTF-8 — the document gives expressions
     * context; a check that must not see a replacement character selects the position instead).
     *
     * @param schema the member schema; must not be null
     * @param value the datum root (may be null for a nullable root)
     * @return the check value (never null)
     */
    static CheckValue convertDocument(Schema schema, Object value) {
        return convert(schema, value, false);
    }

    /**
     * The signature of a position schema, for typed check compilation at artifact-build time. Unions are the
     * caller's to expand (see {@code AvroSchemaEnumeration#candidateSchemas}); a union that reaches this
     * method reports {@link PositionSignature#UNTYPED} — the {@code this} binding compiles as
     * {@code dyn} for such a root.
     *
     * @param schema the position schema (never null)
     * @return the signature (never null)
     */
    static PositionSignature signatureOf(Schema schema) {
        return switch (schema.getType()) {
            case NULL -> PositionSignature.NULL;
            case BOOLEAN -> PositionSignature.BOOL;
            case INT -> "date".equals(logicalTypeOf(schema)) ? PositionSignature.DATE : PositionSignature.INT;
            case LONG -> isTimestamp(schema) ? PositionSignature.TIMESTAMP : PositionSignature.INT;
            case FLOAT, DOUBLE -> PositionSignature.DOUBLE;
            case STRING, ENUM -> PositionSignature.STRING;
            case BYTES -> "decimal".equals(logicalTypeOf(schema)) ? PositionSignature.DECIMAL : PositionSignature.BYTES;
            case FIXED -> PositionSignature.BYTES;
            case MAP, RECORD -> PositionSignature.MAP;
            case ARRAY -> PositionSignature.LIST;
            case UNION -> PositionSignature.UNTYPED;
        };
    }

    /**
     * The schema a union-typed position resolves to for this value; the schema itself otherwise.
     *
     * @param position the slot schema (never null)
     * @param value the datum value (may be null for the null branch)
     * @return the branch schema (never null)
     * @throws ConversionException if a union admits no branch for the value (only reachable on a
     *         non-conforming tree)
     */
    static Schema branchOf(Schema position, Object value) {
        if (position.getType() != Schema.Type.UNION) {
            return position;
        }
        try {
            return position.getTypes().get(GenericData.get().resolveUnion(position, value));
        }
        catch (RuntimeException e) {
            throw new ConversionException("union", "cannot be disjoined to a branch for this value");
        }
    }

    private static CheckValue convert(Schema schema, Object value, boolean strict) {
        if (value == null) {
            if (schema.getType() == Schema.Type.NULL) {
                return CheckValue.Null.INSTANCE;
            }
            if (schema.getType() == Schema.Type.UNION) {
                // resolves the null branch; throws ConversionException when the union has none
                // (only reachable on a non-conforming tree)
                return convert(branchOf(schema, null), null, strict);
            }
            throw new ConversionException(positionType(schema), "holds null at a non-nullable position");
        }
        switch (schema.getType()) {
            case NULL -> {
                return CheckValue.Null.INSTANCE;
            }
            case BOOLEAN -> {
                return new CheckValue.Bool((Boolean) value);
            }
            case INT -> {
                long raw = ((Number) value).longValue();
                if ("date".equals(logicalTypeOf(schema))) {
                    return new CheckValue.Date(LocalDate.ofEpochDay(raw));
                }
                // int and logical time-millis stay raw ints (exact in int64)
                return new CheckValue.Int(raw);
            }
            case LONG -> {
                long raw = ((Number) value).longValue();
                String logical = logicalTypeOf(schema);
                if ("timestamp-millis".equals(logical)) {
                    return new CheckValue.Timestamp(Instant.ofEpochMilli(raw));
                }
                if ("timestamp-micros".equals(logical)) {
                    return new CheckValue.Timestamp(instantFromMicros(raw));
                }
                if ("timestamp-nanos".equals(logical)) {
                    return new CheckValue.Timestamp(instantFromNanos(raw));
                }
                // long and logical time-micros stay raw ints (exact in int64)
                return new CheckValue.Int(raw);
            }
            case FLOAT -> {
                // float→double is the lossless up-cast; never narrow a double-held value hiding in here
                return new CheckValue.Double(value instanceof Float f ? f.doubleValue() : ((Number) value).doubleValue());
            }
            case DOUBLE -> {
                return new CheckValue.Double(((Number) value).doubleValue());
            }
            case STRING -> {
                return stringValue(schema, value, strict);
            }
            case ENUM -> {
                // EnumSymbol's toString() is the symbol; foreign symbols cannot exist post-conformance
                return new CheckValue.String(value.toString());
            }
            case BYTES -> {
                ByteBuffer bytes = asByteBuffer(value);
                if ("decimal".equals(logicalTypeOf(schema))) {
                    return new CheckValue.Decimal(decimalOf(bytes, decimalScale(schema)));
                }
                return new CheckValue.Bytes(ByteString.copyFrom(remaining(bytes)));
            }
            case FIXED -> {
                return new CheckValue.Bytes(ByteString.copyFrom(fixedBytes(value)));
            }
            case UNION -> {
                return convert(branchOf(schema, value), value, strict);
            }
            case RECORD -> {
                if (!(value instanceof GenericRecord record)) {
                    throw new ConversionException(positionType(schema), "is not a record in the datum");
                }
                Map<String, CheckValue> entries = new LinkedHashMap<>();
                for (Schema.Field field : schema.getFields()) {
                    entries.put(field.name(), convert(field.schema(), record.get(field.pos()), strict));
                }
                return new CheckValue.Map(entries);
            }
            case ARRAY -> {
                if (!(value instanceof List<?> items)) {
                    throw new ConversionException(positionType(schema), "is not an array in the datum");
                }
                List<CheckValue> converted = new java.util.ArrayList<>(items.size());
                Schema element = schema.getElementType();
                for (Object item : items) {
                    converted.add(convert(element, item, strict));
                }
                return new CheckValue.List(converted);
            }
            case MAP -> {
                if (!(value instanceof Map<?, ?> entries)) {
                    throw new ConversionException(positionType(schema), "is not a map in the datum");
                }
                Map<String, CheckValue> converted = new LinkedHashMap<>();
                Schema valueSchema = schema.getValueType();
                for (Map.Entry<?, ?> entry : entries.entrySet()) {
                    converted.put(String.valueOf(entry.getKey()), convert(valueSchema, entry.getValue(), strict));
                }
                return new CheckValue.Map(converted);
            }
            default -> throw new ConversionException(positionType(schema), "is not supported");
        }
    }

    private static CheckValue stringValue(Schema schema, Object value, boolean strict) {
        if (!(value instanceof CharSequence sequence)) {
            throw new ConversionException(positionType(schema), "is not a string in the datum");
        }
        if (strict && sequence instanceof Utf8 utf8) {
            // Avro readers copy string bytes without validating them; report malformed UTF-8 rather than
            // hand the checks the JDK's replacement character
            byte[] raw = java.util.Arrays.copyOf(utf8.getBytes(), utf8.getByteLength());
            try {
                return new CheckValue.String(StandardCharsets.UTF_8.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(raw))
                        .toString());
            }
            catch (CharacterCodingException e) {
                throw new ConversionException("string", "does not decode as UTF-8");
            }
        }
        return new CheckValue.String(sequence.toString());
    }

    private static BigDecimal decimalOf(ByteBuffer bytes, int scale) {
        return new BigDecimal(new BigInteger(remaining(bytes)), scale);
    }

    private static byte[] fixedBytes(Object value) {
        if (value instanceof GenericFixed fixed) {
            return fixed.bytes().clone();
        }
        if (value instanceof ByteBuffer buffer) {
            return remaining(buffer);
        }
        if (value instanceof byte[] bytes) {
            return bytes.clone();
        }
        throw new ConversionException("fixed", "is not a fixed in the datum");
    }

    private static ByteBuffer asByteBuffer(Object value) {
        if (value instanceof ByteBuffer buffer) {
            return buffer.duplicate();
        }
        if (value instanceof byte[] bytes) {
            return ByteBuffer.wrap(bytes);
        }
        throw new ConversionException("bytes", "is not bytes in the datum");
    }

    private static byte[] remaining(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        return bytes;
    }

    private static String logicalTypeOf(Schema schema) {
        // Schema.getProp returns null for an absent prop; absent means "no logical type", as "" does here
        return java.util.Objects.requireNonNullElse(schema.getProp("logicalType"), "");
    }

    private static int decimalScale(Schema schema) {
        Object logical = schema.getLogicalType();
        if (logical instanceof org.apache.avro.LogicalTypes.Decimal decimal) {
            return decimal.getScale();
        }
        throw new ConversionException(positionType(schema),
                "declares a decimal logical type but no decimal precision/scale");
    }

    private static boolean isTimestamp(Schema schema) {
        String logical = logicalTypeOf(schema);
        return "timestamp-millis".equals(logical) || "timestamp-micros".equals(logical)
                || "timestamp-nanos".equals(logical);
    }

    private static String positionType(Schema schema) {
        String logical = logicalTypeOf(schema);
        if (!logical.isEmpty()) {
            return logical;
        }
        return schema.getType().getName().toLowerCase(java.util.Locale.ROOT);
    }

    private static Instant instantFromMicros(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long nanos = Math.floorMod(micros, 1_000_000L) * 1_000L;
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private static Instant instantFromNanos(long nanos) {
        long seconds = Math.floorDiv(nanos, 1_000_000_000L);
        long remainder = Math.floorMod(nanos, 1_000_000_000L);
        return Instant.ofEpochSecond(seconds, remainder);
    }
}
