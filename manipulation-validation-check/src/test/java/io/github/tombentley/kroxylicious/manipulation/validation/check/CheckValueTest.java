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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Model semantics: construction invariants, defensive copying, equality.
 */
class CheckValueTest {

    @Test
    void uintAcceptsTheBoundaries() {
        assertThat(new CheckValue.Uint(BigInteger.ZERO).value()).isEqualTo(BigInteger.ZERO);
        assertThat(new CheckValue.Uint(CheckValue.Uint.MAX).value()).isEqualTo(CheckValue.Uint.MAX);
        assertThat(CheckValue.Uint.MAX).isEqualTo(BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
    }

    @Test
    void uintRejectsNegativeAndOverflow() {
        assertThatThrownBy(() -> new CheckValue.Uint(BigInteger.valueOf(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CheckValue.Uint(CheckValue.Uint.MAX.add(BigInteger.ONE)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CheckValue.Uint(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void uintDistinguishesFromIntAtTheBoundary() {
        // Long.MAX_VALUE + 1 is not an Int; it must survive as Uint exactly.
        BigInteger beyond = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE);
        CheckValue.Uint u = new CheckValue.Uint(beyond);
        assertThat(u.value()).isEqualTo(beyond);
    }

    @Test
    void bytesRetainTheirValue() {
        ByteString bytes = ByteString.copyFrom(new byte[]{ 1, 2, 3 });
        CheckValue.Bytes b = new CheckValue.Bytes(bytes);
        assertThat(b.value()).isSameAs(bytes); // ByteString is immutable; no copy needed
        assertThatThrownBy(() -> new CheckValue.Bytes(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void listIsDefensiveAndUnmodifiable() {
        java.util.List<CheckValue> items = new java.util.ArrayList<>(List.of(new CheckValue.Int(1)));
        CheckValue.List list = new CheckValue.List(items);
        items.add(new CheckValue.Int(2));
        assertThat(list.items()).hasSize(1);
        assertThatThrownBy(() -> list.items().add(new CheckValue.Int(3)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void mapPreservesDeclarationOrderAndIsUnmodifiable() {
        Map<String, CheckValue> entries = new HashMap<>();
        entries.put("b", new CheckValue.Int(2));
        entries.put("a", new CheckValue.Int(1));
        // HashMap does not guarantee order; use a LinkedHashMap to test order preservation itself.
        Map<String, CheckValue> ordered = new java.util.LinkedHashMap<>();
        ordered.put("b", new CheckValue.Int(2));
        ordered.put("a", new CheckValue.Int(1));
        CheckValue.Map map = new CheckValue.Map(ordered);
        assertThat(map.entries().keySet()).containsExactly("b", "a");
        assertThatThrownBy(() -> map.entries().put("c", new CheckValue.Int(3)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void mapRejectsNullKeysAndValues() {
        assertThatThrownBy(() -> new CheckValue.Map(java.util.Collections.singletonMap(null, new CheckValue.Int(1))))
                .isInstanceOf(NullPointerException.class);
        Map<String, CheckValue> nullValue = new java.util.HashMap<>();
        nullValue.put("k", null);
        assertThatThrownBy(() -> new CheckValue.Map(nullValue)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void equalityAcrossTheModel() {
        assertThat(new CheckValue.Int(1L)).isEqualTo(new CheckValue.Int(1L));
        assertThat(new CheckValue.Int(1L)).isNotEqualTo(new CheckValue.Int(2L));
        assertThat(new CheckValue.Decimal(new BigDecimal("19.99")))
                .isEqualTo(new CheckValue.Decimal(new BigDecimal("19.99")));
        assertThat(new CheckValue.Decimal(new BigDecimal("19.99")))
                .isNotEqualTo(new CheckValue.Decimal(new BigDecimal("19.990"))); // scale is significant in the model
        assertThat(new CheckValue.Timestamp(Instant.ofEpochSecond(100)))
                .isEqualTo(new CheckValue.Timestamp(Instant.ofEpochSecond(100)));
        assertThat(new CheckValue.Date(LocalDate.of(2024, 2, 29)))
                .isEqualTo(new CheckValue.Date(LocalDate.of(2024, 2, 29)));
        assertThat(CheckValue.Null.INSTANCE).isEqualTo(new CheckValue.Null());
        assertThat(new CheckValue.List(List.of(new CheckValue.Int(1))))
                .isEqualTo(new CheckValue.List(List.of(new CheckValue.Int(1))));
        assertThat(new CheckValue.Map(Map.of("k", new CheckValue.Int(1))))
                .isEqualTo(new CheckValue.Map(Map.of("k", new CheckValue.Int(1))));
    }

    @Test
    void doublePreservesNanAndInfinity() {
        assertThat(new CheckValue.Double(Double.NaN).value()).isNaN();
        assertThat(new CheckValue.Double(Double.POSITIVE_INFINITY).value()).isEqualTo(Double.POSITIVE_INFINITY);
    }

    @Test
    void signatureOfDispatchesEveryKind() {
        assertThat(PositionSignature.of(CheckValue.Null.INSTANCE)).isEqualTo(PositionSignature.NULL);
        assertThat(PositionSignature.of(new CheckValue.Bool(true))).isEqualTo(PositionSignature.BOOL);
        assertThat(PositionSignature.of(new CheckValue.Int(1))).isEqualTo(PositionSignature.INT);
        assertThat(PositionSignature.of(new CheckValue.Uint(BigInteger.ONE))).isEqualTo(PositionSignature.UINT);
        assertThat(PositionSignature.of(new CheckValue.Double(1.5))).isEqualTo(PositionSignature.DOUBLE);
        assertThat(PositionSignature.of(new CheckValue.Decimal(BigDecimal.ONE))).isEqualTo(PositionSignature.DECIMAL);
        assertThat(PositionSignature.of(new CheckValue.String("s"))).isEqualTo(PositionSignature.STRING);
        assertThat(PositionSignature.of(new CheckValue.Bytes(ByteString.EMPTY))).isEqualTo(PositionSignature.BYTES);
        assertThat(PositionSignature.of(new CheckValue.Timestamp(Instant.EPOCH))).isEqualTo(PositionSignature.TIMESTAMP);
        assertThat(PositionSignature.of(new CheckValue.Date(LocalDate.of(2024, 1, 1)))).isEqualTo(PositionSignature.DATE);
        assertThat(PositionSignature.of(new CheckValue.List(List.of()))).isEqualTo(PositionSignature.LIST);
        assertThat(PositionSignature.of(new CheckValue.Map(Map.of()))).isEqualTo(PositionSignature.MAP);
    }
}
