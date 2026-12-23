/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.google.protobuf.ByteString;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The neutral value model every format converter produces, and every check backend consumes. Lossless-or-fails:
 * a position that cannot be represented as one of these kinds is a permanent conversion failure naming the
 * position — never a coerced or truncated value.
 *
 * <p>Kinds, in declaration order: {@link Null}, {@link Bool}, {@link Int}, {@link Uint}, {@link Double},
 * {@link Decimal}, {@link String}, {@link Bytes}, {@link Timestamp}, {@link Date}, {@link List}, {@link Map}.
 * Conversion notes belong to the format bindings (in the format modules); the model itself does
 * exactly one narrowing-free thing: it guarantees the invariants the CEL backend relies on —
 * {@link Uint} holds a value in {@code [0, 2^64 − 1]}, {@link Bytes} is immutable, {@link List} and
 * {@link Map} are unmodifiable and preserve declaration order.</p>
 *
 * <p>{@link Decimal} is exact in the model. CEL has no decimal type; the CEL backend converts it to
 * {@code double} — exact for {@code |v| < 2^53}, documented approximation otherwise. Exact decimal predicates
 * are a demand-gated follow-up, not this model.</p>
 *
 * <p>Instances are produced lazily, one matched position at a time, by the format bindings — unselected
 * data is never converted. Instances are immutable and safe to share.</p>
 */
public sealed interface CheckValue {

    /**
     * The absent position — the value on the wire is explicitly null (Avro {@code null} branch, JSON
     * {@code null}). An absent-on-the-wire position is no position and never reaches a check.
     */
    record Null() implements CheckValue {

        /**
         * The single instance; {@code null} positions compare equal by construction.
         */
        public static final Null INSTANCE = new Null();
    }

    /**
     * A boolean.
     */
    record Bool(boolean value) implements CheckValue {}

    /**
     * A signed 64-bit integer. Exact; no range check is applied (it is an int64 by definition).
     */
    record Int(long value) implements CheckValue {}

    /**
     * An unsigned 64-bit integer (Protobuf {@code uint32}/{@code uint64}/{@code fixed32}/{@code fixed64}),
     * or a non-negative integer beyond int64 range that a JSON binding chose to surface exactly
     * (e.g. {@code BigIntegerNode}). Held as a {@link BigInteger} so values above {@code Long.MAX_VALUE}
     * are exact.
     */
    record Uint(BigInteger value) implements CheckValue {

        /**
         * The largest representable value: 2<sup>64</sup> − 1.
         */
        public static final BigInteger MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

        /**
         * Rejects nulls and out-of-range values.
         * @throws NullPointerException if {@code value} is null
         * @throws IllegalArgumentException if {@code value} is negative or exceeds 2<sup>64</sup> − 1
         */
        public Uint {
            Objects.requireNonNull(value, "value must not be null");
            if (value.signum() < 0 || value.compareTo(MAX) > 0) {
                throw new IllegalArgumentException("uint value out of range [0, 2^64 - 1]");
            }
        }
    }

    /**
     * A double-precision floating point value. Holds {@code float} inputs up-cast losslessly and
     * {@code double} inputs exactly. NaN and infinities are representable and pass through — the CEL
     * backend compares them with double semantics.
     */
    record Double(double value) implements CheckValue {}

    /**
     * An exact decimal (Avro {@code decimal} logical type, Jackson {@code DecimalNode}). Exact in the model;
     * the CEL backend approximates it as {@code double} (exact for {@code |v| < 2^53}).
     */
    record Decimal(BigDecimal value) implements CheckValue {

        /**
         * Rejects a null decimal.
         */
        public Decimal {
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    /**
     * A string. Avro {@code Utf8} that does not decode as UTF-8 never reaches this kind — the binding reports
     * a conversion failure naming the position, never bytes.
     */
    record String(java.lang.String value) implements CheckValue {

        /**
         * Rejects a null string.
         */
        public String {
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    /**
     * Raw bytes (Avro {@code bytes}/{@code fixed}, Protobuf {@code bytes}, JSON {@code binaryValue}).
     * Immutable; {@link ByteString#copyFrom(byte[])} at the binding, zero copies beyond that.
     */
    @SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "ByteString is immutable; it is the canonical byte wrapper for this codebase's CEL path")
    record Bytes(ByteString value) implements CheckValue {

        /**
         * Rejects a null byte string.
         */
        public Bytes {
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    /**
     * An instant (Avro {@code timestamp-*} logical types, Protobuf
     * {@code google.protobuf.Timestamp}).
     */
    record Timestamp(Instant value) implements CheckValue {

        /**
         * Rejects a null instant.
         */
        public Timestamp {
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    /**
     * A calendar date (Avro {@code date} logical type). CEL has no date type; the CEL backend binds it as a
     * {@code timestamp} at midnight UTC — documented there.
     */
    record Date(LocalDate value) implements CheckValue {

        /**
         * Rejects a null date.
         */
        public Date {
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    /**
     * An ordered list of positions (Avro {@code array}, Protobuf repeated field, JSON array). Unmodifiable;
     * elements never null (a null element is {@link Null}).
     */
    record List(java.util.List<CheckValue> items) implements CheckValue {

        /**
         * Defensive-copies into an unmodifiable list.
         */
        public List {
            Objects.requireNonNull(items, "items must not be null");
            items = java.util.List.copyOf(items);
        }
    }

    /**
     * An ordered map of positions (Avro {@code record}/{@code map}, Protobuf message/map field, JSON object).
     * Unmodifiable; keys never null. Preserves declaration order (file order for JSON, schema order for Avro
     * records and Protobuf messages). Map keys along a locator path are canonicalised to strings by the
     * bindings ({@link CheckValues#canonicalMapKey(CheckValue)}); duplicate wire keys are last-wins for
     * check purposes (documented, mirrors readers).
     */
    record Map(java.util.Map<java.lang.String, CheckValue> entries) implements CheckValue {

        /**
         * Defensive-copies into an unmodifiable map preserving iteration order; rejects null keys or values.
         */
        public Map {
            Objects.requireNonNull(entries, "entries must not be null");
            entries = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(entries));
            for (java.util.Map.Entry<java.lang.String, CheckValue> entry : entries.entrySet()) {
                Objects.requireNonNull(entry.getKey(), "map keys must not be null");
                Objects.requireNonNull(entry.getValue(), "map values must not be null");
            }
        }
    }
}
