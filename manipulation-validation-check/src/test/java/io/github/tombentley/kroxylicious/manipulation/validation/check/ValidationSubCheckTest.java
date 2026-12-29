/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ValidationSubCheck}: the kind set (closed vocabulary, list-valued, scalar spelling collapses in),
 * the 4 KiB source cap, the static message rule, the collapse of {@code any}, and the admission union.
 */
class ValidationSubCheckTest {

    @Test
    void kindsMustNotBeEmpty() {
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(), "value > 0", "m"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("kinds");
    }

    @Test
    void nullKindSetRejected() {
        assertThatThrownBy(() -> new ValidationSubCheck(null, "value > 0", "m"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullKindElementRejected() {
        Set<CheckKind> kinds = new java.util.HashSet<>();
        kinds.add(CheckKind.INT);
        kinds.add(null);
        assertThatThrownBy(() -> new ValidationSubCheck(kinds, "value > 0", "m"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void anyAbsorbsTheWholeSet() {
        ValidationSubCheck subCheck = new ValidationSubCheck(Set.of(CheckKind.INT, CheckKind.ANY), "true", "m");
        assertThat(subCheck.kinds()).containsExactly(CheckKind.ANY);
        assertThat(subCheck.isCatchAll()).isTrue();
        assertThat(subCheck.admittedSignatures()).contains(PositionSignature.NULL, PositionSignature.INT,
                PositionSignature.STRING, PositionSignature.MAP);
    }

    @Test
    void admitUnionsTheCollapses() {
        // double admits {DOUBLE, DECIMAL}, timestamp admits {TIMESTAMP, DATE}
        ValidationSubCheck subCheck = new ValidationSubCheck(Set.of(CheckKind.DOUBLE, CheckKind.TIMESTAMP), "true", "m");
        assertThat(subCheck.admits(PositionSignature.DOUBLE)).isTrue();
        assertThat(subCheck.admits(PositionSignature.DECIMAL)).isTrue();
        assertThat(subCheck.admits(PositionSignature.TIMESTAMP)).isTrue();
        assertThat(subCheck.admits(PositionSignature.DATE)).isTrue();
        assertThat(subCheck.admits(PositionSignature.INT)).isFalse();
        assertThat(subCheck.admittedSignatures()).containsExactlyInAnyOrder(
                PositionSignature.DOUBLE, PositionSignature.DECIMAL, PositionSignature.TIMESTAMP, PositionSignature.DATE);
    }

    @Test
    void blankCheckRejected() {
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(CheckKind.INT), "   ", "m"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("check");
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(CheckKind.INT), "", "m"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void blankMessageRejected() {
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(CheckKind.INT), "value > 0", " "))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("message");
    }

    @Test
    void checkSourceCapIsEnforcedInUtf8Bytes() {
        String ascii = "1".repeat(ValidationSubCheck.MAX_CHECK_SOURCE_BYTES);
        assertThat(new ValidationSubCheck(Set.of(CheckKind.INT), ascii, "m").check()).isEqualTo(ascii);
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(CheckKind.INT), ascii + "1", "m"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source cap");
        // Multibyte: 2-byte code points count double against the cap even when the UTF-16 length is smaller.
        String twoByte = "é".repeat(ValidationSubCheck.MAX_CHECK_SOURCE_BYTES / 2 + 1); // 2 * (2048 + 1) bytes
        assertThat(twoByte.length()).isLessThan(ValidationSubCheck.MAX_CHECK_SOURCE_BYTES);
        assertThat(twoByte.getBytes(StandardCharsets.UTF_8).length).isGreaterThan(ValidationSubCheck.MAX_CHECK_SOURCE_BYTES);
        assertThatThrownBy(() -> new ValidationSubCheck(Set.of(CheckKind.INT), twoByte, "m"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source cap");
    }

    @Test
    void ofParsesScalarAndListSpellings() {
        ValidationSubCheck scalar = ValidationSubCheck.of(List.of("string"), "value.size() > 0", "m");
        assertThat(scalar.kinds()).containsExactly(CheckKind.STRING);
        ValidationSubCheck list = ValidationSubCheck.of(List.of("int", "uint"), "value > 0", "m");
        assertThat(list.kinds()).containsExactlyInAnyOrder(CheckKind.INT, CheckKind.UINT);
        assertThatThrownBy(() -> ValidationSubCheck.of(List.of(), "value > 0", "m"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ValidationSubCheck.of(List.of("duration"), "value > 0", "m"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duration");
    }
}
