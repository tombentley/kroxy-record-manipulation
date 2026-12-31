/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;

import com.fasterxml.jackson.databind.JsonNode;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The coercion engine: turns the configured replacement (the {@code with} YAML literal, bound as a Jackson
 * {@code JsonNode}, or the {@code withBase64} payload, decoded to bytes at configuration time) into a value
 * that conforms to a position's Avro {@link Schema}.
 *
 * <p>The rules, in full (see the module README and the class Javadoc of {@link AvroRedaction} for the
 * configuration surface):</p>
 * <ul>
 *   <li>a JSON integer coerces to {@code int} (in range) / {@code long} (in range); a JSON number coerces
 *       to {@code float} / {@code double} — never to {@code int}/{@code long}, never narrowing from a
 *       fractional source;</li>
 *   <li>a JSON boolean coerces to {@code boolean}; nothing else does;</li>
 *   <li>a JSON string coerces to {@code string} (as a {@link Utf8}), to an {@code enum} (the symbol must
 *       exist in the enum), or to a {@code decimal} (the string must parse as a {@code BigDecimal} whose
 *       {@code scale()} fits the schema's decimal scale and whose unscaled value fits its precision);</li>
 *   <li>a {@code withBase64} payload coerces to {@code bytes} and {@code fixed} positions — verbatim bytes,
 *       length checked against the {@code fixed} size — regardless of any logical type the position carries
 *       (a decimal position is raw bytes to this path; use {@code with: "12.30"} to write a decimal);</li>
 *   <li>a JSON null coerces only to a {@code null} position (or a union branch of type {@code null});</li>
 *   <li>a JSON object coerces to a {@code record} (recursively, per field; extra keys are an error, missing
 *       fields are an error — no defaults are invented), or to a {@code map} (recursively, per value; keys
 *       are carried as {@code Utf8}), or — into a {@code union} — to the first declaration-order branch the
 *       value coerces to;</li>
 *   <li>a JSON array coerces to an {@code array} (recursively, per element), or — into a union — to the
 *       first declaration-order branch the value coerces to;</li>
 *   <li>unions are tried in declaration order and the first branch the value fully coerces to wins; no
 *       branch coercing is a failure. A union slot's replacement is the branch value — the tree carries no
 *       union wrapper;</li>
 *   <li>everything else is a failure.</li>
 * </ul>
 *
 * <p>A whole subtree may be replaced with a conforming YAML literal: the recursion builds real
 * {@code GenericData} trees ({@code GenericData.Record} with the position's {@code Schema},
 * {@code GenericData.Array} with the position's {@code Schema}, {@code GenericData.Fixed},
 * {@code GenericData.EnumSymbol}, {@code Utf8} strings and keys), so the re-encode downstream of the walk
 * sees exactly the shapes the reader would have produced.</p>
 *
 * <p>Coercion is total and deterministic: same source, same schema, same result. Failures raise
 * {@link CoercionException}, which carries only the expected-type rendering — never a payload byte and
 * never a replacement fragment — so a failure message can name the position's type without leaking anything.
 * The walk of the configured literal is capped at {@link #MAX_DEPTH} container levels.</p>
 */
final class RedactionCoercion {

    /** Depth cap for the walk over the configured literal; mirrors the record-tree walk cap. */
    private static final int MAX_DEPTH = 1024;

    /** Breadth cap for rendering a schema for a failure message. */
    private static final int DESCRIBE_LIMIT = 120;

    private RedactionCoercion() {
    }

    /**
     * The configured replacement, decoded at configuration time.
     */
    sealed interface Source {

        /** The {@code with} YAML literal. */
        record Json(JsonNode node) implements Source {

            public Json {
                java.util.Objects.requireNonNull(node, "node");
            }
        }

        /** The {@code withBase64} payload, already base64-decoded at configuration time. */
        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("EI_EXPOSE_REP") // deliberate: the decoded bytes are shared read-only; the encoder never mutates them and the type is package-private
        record Bytes(byte[] bytes) implements Source {

            public Bytes {
                bytes = java.util.Objects.requireNonNull(bytes, "bytes").clone();
            }
        }
    }

    /**
     * Raised when a configured replacement cannot coerce to the position's schema. Carries the expected-type
     * rendering only; the caller adds the path, locator and entry label it knows.
     */
    static final class CoercionException extends RuntimeException {

        private final String expected;

        private CoercionException(String expected) {
            super(expected);
            this.expected = expected;
        }

        /** The expected-type rendering; never carries replacement content. */
        String expected() {
            return expected;
        }
    }

    /**
     * Coerces {@code source} against {@code target}.
     *
     * @param source the configured replacement (never null)
     * @param target the schema of the position to coerce for (never null)
     * @return the replacement value, in the Avro generic-tree representation; {@code null} only for a
     *         {@code null} position
     * @throws CoercionException if the replacement cannot coerce to {@code target}
     */
    static @Nullable Object coerce(Source source, Schema target) {
        java.util.Objects.requireNonNull(source, "source");
        java.util.Objects.requireNonNull(target, "target");
        return coerce(source, target, 0);
    }

    private static @Nullable Object coerce(Source source, Schema target, int depth) {
        if (depth > MAX_DEPTH) {
            throw new CoercionException("the configured replacement nests deeper than " + MAX_DEPTH + " levels");
        }
        return switch (target.getType()) {
            case NULL -> {
                if (source instanceof Source.Json json && json.node().isNull()) {
                    yield null;
                }
                throw new CoercionException(describe(target, 0));
            }
            case BOOLEAN -> {
                if (source instanceof Source.Json json && json.node().isBoolean()) {
                    yield json.node().booleanValue();
                }
                throw new CoercionException(describe(target, 0));
            }
            case INT -> {
                int value = intValue(source, target);
                yield value;
            }
            case LONG -> {
                long value = longValue(source, target);
                yield value;
            }
            case FLOAT -> {
                double d = number(source, target);
                float f = (float) d;
                if (!Float.isFinite(f) && Double.isFinite(d)) {
                    // a finite source narrowed to a non-finite float — refuse rather than emit an unrepresentable stand-in
                    throw new CoercionException(describe(target, 0));
                }
                yield f;
            }
            case DOUBLE -> number(source, target);
            case STRING -> {
                if (source instanceof Source.Json json && json.node().isTextual()) {
                    yield new Utf8(json.node().textValue());
                }
                throw new CoercionException(describe(target, 0));
            }
            case ENUM -> {
                if (source instanceof Source.Json json && json.node().isTextual()) {
                    String symbol = json.node().textValue();
                    if (target.getEnumSymbols().contains(symbol)) {
                        yield new GenericData.EnumSymbol(target, symbol);
                    }
                }
                throw new CoercionException(describe(target, 0));
            }
            case BYTES -> {
                if (source instanceof Source.Bytes bytes) {
                    yield ByteBuffer.wrap(bytes.bytes());
                }
                if (decimalOf(target) != null && source instanceof Source.Json json && json.node().isTextual()) {
                    yield ByteBuffer.wrap(decimalUnscaled(json.node().textValue(), target));
                }
                throw new CoercionException(describe(target, 0));
            }
            case FIXED -> {
                int size = target.getFixedSize();
                if (source instanceof Source.Bytes bytes) {
                    byte[] raw = bytes.bytes();
                    if (raw.length != size) {
                        throw new CoercionException(describe(target, 0));
                    }
                    yield new GenericData.Fixed(target, raw);
                }
                if (decimalOf(target) != null && source instanceof Source.Json json && json.node().isTextual()) {
                    byte[] unscaled = decimalUnscaled(json.node().textValue(), target);
                    yield new GenericData.Fixed(target, padded(unscaled, size, target));
                }
                throw new CoercionException(describe(target, 0));
            }
            case RECORD -> record(source, target, depth);
            case ARRAY -> array(source, target, depth);
            case MAP -> map(source, target, depth);
            case UNION -> {
                // declaration order is the contract: the first branch the value fully coerces to wins;
                // a branch either coerces wholly or not at all
                for (Schema branch : target.getTypes()) {
                    try {
                        yield coerce(source, branch, depth + 1);
                    }
                    catch (CoercionException ignored) {
                        // try the next branch
                    }
                }
                throw new CoercionException(describe(target, 0));
            }
        };
    }

    private static Object record(Source source, Schema target, int depth) {
        if (!(source instanceof Source.Json json) || !json.node().isObject()) {
            throw new CoercionException(describe(target, 0));
        }
        JsonNode node = json.node();
        for (Schema.Field field : target.getFields()) {
            if (node.get(field.name()) == null) {
                throw new CoercionException(describe(target, 0) + " (missing field '" + field.name() + "')");
            }
        }
        Iterator<String> names = node.fieldNames();
        while (names.hasNext()) {
            String name = names.next();
            if (target.getField(name) == null) {
                throw new CoercionException(describe(target, 0) + " (no field '" + name + "')");
            }
        }
        GenericData.Record record = new GenericData.Record(target);
        for (Schema.Field field : target.getFields()) {
            record.put(field.pos(),
                    coerce(new Source.Json(node.get(field.name())), field.schema(), depth + 1));
        }
        return record;
    }

    private static Object array(Source source, Schema target, int depth) {
        if (!(source instanceof Source.Json json) || !json.node().isArray()) {
            throw new CoercionException(describe(target, 0));
        }
        JsonNode node = json.node();
        Schema element = target.getElementType();
        GenericData.Array<Object> out = new GenericData.Array<>(node.size(), target);
        for (JsonNode item : node) {
            out.add(coerce(new Source.Json(item), element, depth + 1));
        }
        return out;
    }

    private static Object map(Source source, Schema target, int depth) {
        if (!(source instanceof Source.Json json) || !json.node().isObject()) {
            throw new CoercionException(describe(target, 0));
        }
        Schema valueType = target.getValueType();
        Map<Utf8, Object> out = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = json.node().properties().iterator();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            out.put(new Utf8(field.getKey()),
                    coerce(new Source.Json(field.getValue()), valueType, depth + 1));
        }
        return out;
    }

    /** JSON number, or a failure naming {@code target}. */
    private static double number(Source source, Schema target) {
        if (!(source instanceof Source.Json json) || !json.node().isNumber()) {
            throw new CoercionException(describe(target, 0));
        }
        return json.node().doubleValue();
    }

    /** JSON integer that fits an {@code int}, or a failure naming {@code target}. */
    private static int intValue(Source source, Schema target) {
        long value = longValue(source, target);
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw new CoercionException(describe(target, 0));
        }
        return (int) value;
    }

    /** JSON integer that fits a {@code long}, or a failure naming {@code target}. */
    private static long longValue(Source source, Schema target) {
        if (!(source instanceof Source.Json json) || !json.node().isIntegralNumber()) {
            throw new CoercionException(describe(target, 0));
        }
        JsonNode node = json.node();
        if (node.isBigInteger()) {
            BigInteger big = node.bigIntegerValue();
            if (big.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0
                    || big.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) < 0) {
                throw new CoercionException(describe(target, 0));
            }
            return big.longValue();
        }
        return node.longValue();
    }

    /** The decimal logical type of {@code schema}, or null when it carries none. */
    private static @Nullable org.apache.avro.LogicalTypes.Decimal decimalOf(Schema schema) {
        Object logical = schema.getLogicalType();
        return logical instanceof org.apache.avro.LogicalTypes.Decimal decimal ? decimal : null;
    }

    /**
     * Parses {@code text} as a {@code BigDecimal} and returns its unscaled bytes, enforcing the schema's
     * decimal scale and precision. The decimal is rescaled exactly (widening only); an excess of fractional
     * digits beyond the schema's scale is a failure, as is an unscaled value exceeding the precision.
     */
    private static byte[] decimalUnscaled(String text, Schema target) {
        final BigDecimal parsed;
        try {
            parsed = new BigDecimal(text);
        }
        catch (NumberFormatException e) {
            throw new CoercionException(describe(target, 0));
        }
        org.apache.avro.LogicalTypes.Decimal decimal = decimalOf(target);
        if (decimal == null) {
            throw new CoercionException(describe(target, 0)); // unreachable from the call sites
        }
        int scale = decimal.getScale();
        if (parsed.scale() > scale) {
            // more fractional digits than the schema can represent — refusing to round silently
            throw new CoercionException(describe(target, 0));
        }
        BigDecimal fitted = parsed.setScale(scale);
        int digits = fitted.unscaledValue().abs().toString().length();
        if (digits > decimal.getPrecision()) {
            throw new CoercionException(describe(target, 0));
        }
        return fitted.unscaledValue().toByteArray();
    }

    /** Left-pads two's-complement {@code unscaled} bytes to exactly {@code size}, sign-extended. */
    private static byte[] padded(byte[] unscaled, int size, Schema target) {
        if (unscaled.length > size) {
            throw new CoercionException(describe(target, 0));
        }
        byte[] out = new byte[size];
        if (unscaled.length > 0 && unscaled[0] < 0) {
            Arrays.fill(out, (byte) 0xFF);
        }
        System.arraycopy(unscaled, 0, out, size - unscaled.length, unscaled.length);
        return out;
    }

    /**
     * A short rendering of {@code schema} for failure messages: the expected type, nothing else. Recursive
     * schemas are truncated; the whole rendering is bounded.
     */
    static String describe(Schema schema) {
        String rendered = describe(schema, 0);
        return rendered.length() <= DESCRIBE_LIMIT
                ? rendered
                : rendered.substring(0, DESCRIBE_LIMIT - 1) + "…";
    }

    private static String describe(Schema schema, int depth) {
        if (depth > 4) {
            return "…";
        }
        return switch (schema.getType()) {
            case NULL -> "null";
            case BOOLEAN -> "boolean";
            case INT -> "int";
            case LONG -> "long";
            case FLOAT -> "float";
            case DOUBLE -> "double";
            case STRING -> "string";
            case BYTES -> {
                org.apache.avro.LogicalTypes.Decimal decimal = decimalOf(schema);
                yield decimal != null
                        ? "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")"
                        : "bytes";
            }
            case FIXED -> {
                org.apache.avro.LogicalTypes.Decimal decimal = decimalOf(schema);
                yield decimal != null
                        ? "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")"
                        : "fixed(" + schema.getFixedSize() + ")";
            }
            case ENUM -> "enum " + schema.getFullName();
            case RECORD -> "record " + schema.getFullName();
            case ARRAY -> "array(" + describe(schema.getElementType(), depth + 1) + ")";
            case MAP -> "map(" + describe(schema.getValueType(), depth + 1) + ")";
            case UNION -> {
                StringBuilder sb = new StringBuilder("union(");
                for (int i = 0; i < schema.getTypes().size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    sb.append(describe(schema.getTypes().get(i), depth + 1));
                }
                yield sb.append(')').toString();
            }
        };
    }
}
