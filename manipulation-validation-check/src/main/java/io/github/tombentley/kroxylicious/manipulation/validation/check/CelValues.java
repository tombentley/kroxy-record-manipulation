/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigInteger;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.google.common.primitives.UnsignedLong;
import com.google.protobuf.ByteString;

import dev.cel.common.values.NullValue;

/**
 * Conversion from the model to the raw Java values the CEL activation accepts. The mapping is deliberately
 * exact for the CEL type system:
 * {@code Int} → {@code long} (int64), {@code Uint} → {@link UnsignedLong} (uint64, exact beyond
 * {@code Long.MAX_VALUE}), {@code Double} → {@code double}, {@code Decimal} → {@code double} (documented
 * approximation, CEL has no decimal), {@code String} → {@code String}, {@code Bytes} → {@link ByteString},
 * {@code Timestamp} and {@code Date} → {@link com.google.protobuf.Timestamp} (CEL has no date; a
 * {@code Date} binds as a timestamp at midnight UTC). {@code Null} → {@code NullValue}. {@code List}/{@code Map} convert recursively to Java
 * collections in declaration order; the engine rebuilds its own immutable map from the entries, which does
 * not rely on (or preserve) iteration order — no check may observe key order.
 */
final class CelValues {

    private CelValues() {
    }

    static Object toActivation(CheckValue value) {
        return switch (value) {
            case CheckValue.Null ignored -> NullValue.NULL_VALUE;
            case CheckValue.Bool b -> b.value();
            case CheckValue.Int i -> i.value();
            case CheckValue.Uint u -> toUnsignedLong(u.value());
            case CheckValue.Double d -> d.value();
            case CheckValue.Decimal dec -> dec.value().doubleValue();
            case CheckValue.String s -> s.value();
            case CheckValue.Bytes b -> b.value();
            case CheckValue.Timestamp t -> toProtoTimestamp(t.value());
            case CheckValue.Date d -> toProtoTimestamp(d.value().atStartOfDay().toInstant(ZoneOffset.UTC));
            case CheckValue.List list -> toActivationList(list.items());
            case CheckValue.Map map -> toActivationMap(map.entries());
        };
    }

    private static UnsignedLong toUnsignedLong(BigInteger value) {
        // value is range-checked to [0, 2^64 - 1] by CheckValue.Uint's constructor
        return UnsignedLong.valueOf(value);
    }

    private static com.google.protobuf.Timestamp toProtoTimestamp(Instant value) {
        // The activation converter understands protobuf Timestamp natively (a raw Instant would reach the
        // engine as an opaque value and never compare). Nanosecond precision carries through exactly.
        return com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(value.getEpochSecond())
                .setNanos(value.getNano())
                .build();
    }

    private static List<Object> toActivationList(List<CheckValue> items) {
        List<Object> out = new ArrayList<>(items.size());
        for (CheckValue item : items) {
            out.add(toActivation(item));
        }
        return out;
    }

    private static Map<String, Object> toActivationMap(Map<String, CheckValue> entries) {
        Map<String, Object> out = new LinkedHashMap<>(entries.size());
        for (Map.Entry<String, CheckValue> entry : entries.entrySet()) {
            out.put(entry.getKey(), toActivation(entry.getValue()));
        }
        return out;
    }
}
