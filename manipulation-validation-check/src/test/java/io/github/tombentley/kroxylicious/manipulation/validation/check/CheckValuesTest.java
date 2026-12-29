/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigInteger;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CheckValues#canonicalMapKey(CheckValue)}: the one canonicalisation rule every binding uses for map keys.
 */
class CheckValuesTest {

    @Test
    void intKeysRenderAsCanonicalDecimal() {
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Int(0))).isEqualTo("0");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Int(42))).isEqualTo("42");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Int(-42))).isEqualTo("-42");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Int(Long.MAX_VALUE))).isEqualTo("9223372036854775807");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Int(Long.MIN_VALUE))).isEqualTo("-9223372036854775808");
    }

    @Test
    void uintKeysRenderBeyondInt64() {
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Uint(new BigInteger("18446744073709551615"))))
                .isEqualTo("18446744073709551615");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Uint(BigInteger.valueOf(7)))).isEqualTo("7");
    }

    @Test
    void boolKeysRenderAsTrueAndFalse() {
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Bool(true))).isEqualTo("true");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.Bool(false))).isEqualTo("false");
    }

    @Test
    void stringKeysPassThroughUnchanged() {
        assertThat(CheckValues.canonicalMapKey(new CheckValue.String("already a string"))).isEqualTo("already a string");
        assertThat(CheckValues.canonicalMapKey(new CheckValue.String(""))).isEqualTo("");
    }

    @Test
    void otherScalarsAreRejected() {
        assertThatThrownBy(() -> CheckValues.canonicalMapKey(CheckValue.Null.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CheckValues.canonicalMapKey(new CheckValue.Double(1.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CheckValues.canonicalMapKey(new CheckValue.List(java.util.List.of())))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
