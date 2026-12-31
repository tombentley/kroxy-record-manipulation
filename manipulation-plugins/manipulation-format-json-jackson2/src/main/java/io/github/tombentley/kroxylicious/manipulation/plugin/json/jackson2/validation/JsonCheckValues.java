/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BinaryNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.google.protobuf.ByteString;

import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;

/**
 * The {@link JsonNode} &rarr; {@link CheckValue} conversion matrix — one matched position at a time, lossless
 * or fails, never coerces. The matrix (JSON plan, Decision 4):
 *
 * <table>
 * <caption>JsonNode to CheckValue</caption>
 * <tr><th>JsonNode</th><th>CheckValue</th><th>CEL type</th></tr>
 * <tr><td>{@code TextNode}</td><td>{@code String}</td><td>{@code string}</td></tr>
 * <tr><td>{@code IntNode}, {@code ShortNode}, {@code ByteNode}</td><td>{@code Int}</td><td>{@code int}</td></tr>
 * <tr><td>{@code LongNode}</td><td>{@code Int(long)}</td><td>{@code int}</td></tr>
 * <tr><td>{@code BigIntegerNode}</td><td>{@code Int} (within int64) else {@code Uint(BigInteger)} (within uint64), else conversion failure</td><td>{@code int} / {@code uint}</td></tr>
 * <tr><td>{@code DecimalNode}, {@code FloatNode}</td><td>{@code Decimal(BigDecimal)}</td><td>{@code double} (approximated by CEL)</td></tr>
 * <tr><td>{@code DoubleNode}</td><td>{@code Double}</td><td>{@code double}</td></tr>
 * <tr><td>{@code BooleanNode}</td><td>{@code Bool}</td><td>{@code bool}</td></tr>
 * <tr><td>{@code BinaryNode}</td><td>{@code Bytes}</td><td>{@code bytes}</td></tr>
 * <tr><td>{@code NullNode}</td><td>{@code Null}</td><td>{@code null}</td></tr>
 * <tr><td>{@code ObjectNode}</td><td>{@code Map} (file order)</td><td>{@code map}</td></tr>
 * <tr><td>{@code ArrayNode}</td><td>{@code List}</td><td>{@code list}</td></tr>
 * </table>
 *
 * <p>{@code MissingNode} (which the strict codec never produces) is treated as {@code Null} — a position that
 * is present-with-missing-content is an ordinary {@code kind: null} match. A {@code BigIntegerNode} beyond
 * uint64, or a negative one beyond int64, has no lossless representation and is a conversion failure. Any node
 * outside the matrix (e.g. {@code POJONode}, only constructible programmatically) is a conversion failure.
 * Conversion failures name the node class, never the value.</p>
 *
 * <p>{@code DoubleNode} is reachable only under a mapper relaxation
 * ({@code USE_FLOAT_FOR_DOUBLE}/{@code USE_DOUBLE_FOR_FLOATS}); the strict codec reads every non-integer
 * literal as {@code DecimalNode}.</p>
 *
 * <p>Instances are stateless and thread-safe.</p>
 */
final class JsonCheckValues {

    private JsonCheckValues() {
    }

    /**
     * Converts the node at one matched position.
     * @param node the matched node (never null)
     * @return the converted value (never null)
     * @throws ConversionException if the node has no lossless representation — naming the node class, never the value
     */
    static CheckValue convert(JsonNode node) {
        if (node.isTextual()) {
            return new CheckValue.String(node.textValue());
        }
        if (node.isIntegralNumber()) {
            if (node.isBigInteger()) {
                return fromBigInteger(node.bigIntegerValue(), node.getClass().getSimpleName());
            }
            // ByteNode, ShortNode, IntNode, LongNode — all within int64 by construction
            return new CheckValue.Int(node.longValue());
        }
        if (node instanceof DecimalNode || node instanceof FloatNode) {
            return new CheckValue.Decimal(node.decimalValue());
        }
        if (node instanceof DoubleNode) {
            return new CheckValue.Double(node.doubleValue());
        }
        if (node.isBoolean()) {
            return new CheckValue.Bool(node.booleanValue());
        }
        if (node instanceof BinaryNode) {
            final byte[] bytes;
            try {
                bytes = node.binaryValue();
            }
            catch (IOException | RuntimeException e) {
                throw new ConversionException(node.getClass().getSimpleName());
            }
            return new CheckValue.Bytes(ByteString.copyFrom(bytes));
        }
        if (node instanceof NullNode || node instanceof MissingNode) {
            return CheckValue.Null.INSTANCE;
        }
        if (node.isObject()) {
            Map<String, CheckValue> entries = new LinkedHashMap<>();
            var fields = node.properties();
            for (var field : fields) {
                entries.put(field.getKey(), convert(field.getValue()));
            }
            return new CheckValue.Map(entries);
        }
        if (node.isArray()) {
            List<CheckValue> items = new ArrayList<>(node.size());
            for (JsonNode element : node) {
                items.add(convert(element));
            }
            return new CheckValue.List(items);
        }
        throw new ConversionException(node.getClass().getSimpleName());
    }

    private static CheckValue fromBigInteger(BigInteger value, String nodeClass) {
        if (value.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) <= 0
                && value.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) >= 0) {
            return new CheckValue.Int(value.longValueExact());
        }
        if (value.signum() >= 0 && value.compareTo(CheckValue.Uint.MAX) <= 0) {
            return new CheckValue.Uint(value);
        }
        throw new ConversionException(nodeClass);
    }
}
