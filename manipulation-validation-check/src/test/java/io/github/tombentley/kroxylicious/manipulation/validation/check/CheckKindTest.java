/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.Set;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CheckKind}: the closed CEL-name vocabulary — parsing, the collapse rules and the
 * signature admission mapping.
 */
class CheckKindTest {

    @Test
    void vocabularyIsExactlyTheCelSimpleTypeNamesPlusAny() {
        assertThat(CheckKind.values()).extracting(Enum::name)
                .containsExactly("BOOL", "INT", "UINT", "DOUBLE", "STRING", "BYTES", "TIMESTAMP", "NULL",
                        "MAP", "LIST", "ANY");
    }

    @Test
    void parsesEveryLegalToken() {
        assertThat(CheckKind.parse("bool")).isEqualTo(CheckKind.BOOL);
        assertThat(CheckKind.parse("int")).isEqualTo(CheckKind.INT);
        assertThat(CheckKind.parse("uint")).isEqualTo(CheckKind.UINT);
        assertThat(CheckKind.parse("double")).isEqualTo(CheckKind.DOUBLE);
        assertThat(CheckKind.parse("string")).isEqualTo(CheckKind.STRING);
        assertThat(CheckKind.parse("bytes")).isEqualTo(CheckKind.BYTES);
        assertThat(CheckKind.parse("timestamp")).isEqualTo(CheckKind.TIMESTAMP);
        assertThat(CheckKind.parse("null")).isEqualTo(CheckKind.NULL);
        assertThat(CheckKind.parse("map")).isEqualTo(CheckKind.MAP);
        assertThat(CheckKind.parse("list")).isEqualTo(CheckKind.LIST);
        assertThat(CheckKind.parse("any")).isEqualTo(CheckKind.ANY);
    }

    @Test
    void parseToleratesCaseAndWhitespace() {
        assertThat(CheckKind.parse(" String ")).isEqualTo(CheckKind.STRING);
        assertThat(CheckKind.parse("INT")).isEqualTo(CheckKind.INT);
        assertThat(CheckKind.parse("Any")).isEqualTo(CheckKind.ANY);
    }

    @Test
    void durationIsRejected() {
        // CEL has no duration binding to a CheckValue kind — Protobuf Durations convert to maps (ADR 0026).
        assertThatThrownBy(() -> CheckKind.parse("duration"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duration")
                .hasMessageContaining("bool"); // the message lists the legal set
    }

    @Test
    void unknownKindsAreRejectedWithTheClosedSetInTheMessage() {
        assertThatThrownBy(() -> CheckKind.parse("date"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bool").hasMessageContaining("any");
        assertThatThrownBy(() -> CheckKind.parse(""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CheckKind.parse("int32"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullTokenRejected() {
        assertThatThrownBy(() -> CheckKind.parse(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void tokenRoundTripsThroughParse() {
        for (CheckKind kind : CheckKind.values()) {
            assertThat(CheckKind.parse(kind.token())).isEqualTo(kind);
        }
    }

    @Test
    void decimalBindsAsDoubleAndDateAsTimestamp() {
        assertThat(CheckKind.DOUBLE.admits(PositionSignature.DOUBLE)).isTrue();
        assertThat(CheckKind.DOUBLE.admits(PositionSignature.DECIMAL)).isTrue();
        assertThat(CheckKind.DOUBLE.admits(PositionSignature.INT)).isFalse();
        assertThat(CheckKind.TIMESTAMP.admits(PositionSignature.TIMESTAMP)).isTrue();
        assertThat(CheckKind.TIMESTAMP.admits(PositionSignature.DATE)).isTrue();
        assertThat(CheckKind.TIMESTAMP.admits(PositionSignature.STRING)).isFalse();
    }

    @Test
    void anyAdmitsEveryConcreteSignature() {
        Set<PositionSignature> admitted = CheckKind.ANY.admittedSignatures();
        assertThat(admitted).containsExactlyInAnyOrder(
                PositionSignature.NULL, PositionSignature.BOOL, PositionSignature.INT, PositionSignature.UINT,
                PositionSignature.DOUBLE, PositionSignature.DECIMAL, PositionSignature.STRING,
                PositionSignature.BYTES, PositionSignature.TIMESTAMP, PositionSignature.DATE,
                PositionSignature.MAP, PositionSignature.LIST);
        assertThat(admitted).doesNotContain(PositionSignature.UNTYPED);
    }

    @Test
    void scalarKindsAdmitOneSignatureExceptTheCollapses() {
        assertThat(CheckKind.BOOL.admittedSignatures()).containsExactly(PositionSignature.BOOL);
        assertThat(CheckKind.INT.admittedSignatures()).containsExactly(PositionSignature.INT);
        assertThat(CheckKind.UINT.admittedSignatures()).containsExactly(PositionSignature.UINT);
        assertThat(CheckKind.STRING.admittedSignatures()).containsExactly(PositionSignature.STRING);
        assertThat(CheckKind.BYTES.admittedSignatures()).containsExactly(PositionSignature.BYTES);
        assertThat(CheckKind.NULL.admittedSignatures()).containsExactly(PositionSignature.NULL);
        assertThat(CheckKind.MAP.admittedSignatures()).containsExactly(PositionSignature.MAP);
        assertThat(CheckKind.LIST.admittedSignatures()).containsExactly(PositionSignature.LIST);
    }
}
