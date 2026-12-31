/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget.Kind;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Envelope and per-function argument rules for the member-target grammar; round-trips through the
 * configuration spelling.
 */
class RecordMemberTargetTest {

    static Stream<Arguments> validTargets() {
        return Stream.of(
                Arguments.of("recordKey", Kind.KEY, null),
                Arguments.of("recordValue", Kind.VALUE, null),
                Arguments.of("headersWithKey(x-trace-id)", Kind.HEADERS_WITH_KEY, "x-trace-id"),
                // keyword case-insensitivity
                Arguments.of("recordkey", Kind.KEY, null),
                Arguments.of("RECORDKEY", Kind.KEY, null),
                Arguments.of("RecordKey", Kind.KEY, null),
                Arguments.of("recordvalue", Kind.VALUE, null),
                Arguments.of("RECORDVALUE", Kind.VALUE, null),
                Arguments.of("HEADERSWITHKEY(x)", Kind.HEADERS_WITH_KEY, "x"),
                Arguments.of("headerswithkey(x)", Kind.HEADERS_WITH_KEY, "x"),
                // surrounding whitespace is ignored
                Arguments.of("  recordKey  ", Kind.KEY, null),
                Arguments.of("headersWithKey( x-trace-id )", Kind.HEADERS_WITH_KEY, "x-trace-id"),
                Arguments.of(" headersWithKey(a, b) ", Kind.HEADERS_WITH_KEY, "a, b"),
                // the argument is exact and case-sensitive
                Arguments.of("headersWithKey(X-Trace-Id)", Kind.HEADERS_WITH_KEY, "X-Trace-Id"),
                // a header name may itself contain an equals sign or a digit
                Arguments.of("headersWithKey(x-1=a)", Kind.HEADERS_WITH_KEY, "x-1=a"));
    }

    @ParameterizedTest
    @MethodSource("validTargets")
    void parsesValidTargets(String spelling, Kind kind, String headerName) {
        RecordMemberTarget target = RecordMemberTarget.parse(spelling);

        assertThat(target.kind()).isEqualTo(kind);
        assertThat(target.headerName()).isEqualTo(headerName);
    }

    @ParameterizedTest
    @MethodSource("validTargets")
    void canonicalSpellingRoundTrips(String spelling, Kind kind, String headerName) {
        String canonical = RecordMemberTarget.parse(spelling).toString();
        RecordMemberTarget reparsed = RecordMemberTarget.parse(canonical);

        assertThat(reparsed.kind()).isEqualTo(kind);
        assertThat(reparsed.headerName()).isEqualTo(headerName);
        assertThat(reparsed.toString()).isEqualTo(canonical);
    }

    @Test
    void canonicalSpellingsAreTheDocumentedOnes() {
        assertThat(RecordMemberTarget.parse("recordkey").toString()).isEqualTo("recordKey");
        assertThat(RecordMemberTarget.parse("RECORDVALUE").toString()).isEqualTo("recordValue");
        assertThat(RecordMemberTarget.parse("headerswithkey(x)").toString()).isEqualTo("headersWithKey(x)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "   ",
            "recordkey(",
            "recordkey)",
            "recordkey)x(",
            "recordKey()",
            "recordValue(x)",
            "recordKey(extra)",
            "headerWithKey(x)",
            "headersWithKey",
            "headersWithKey()",
            "headersWithKey(   )",
            "headersWithKey((x))",
            "headersWithKey(a)b)",
            "headersWithKey(x)y",
            "nonsense",
            "record-key",
            "record1",
            "headersWithKey x",
            "1recordKey",
    })
    void rejectsInvalidTargets(String spelling) {
        assertThatThrownBy(() -> RecordMemberTarget.parse(spelling))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectionMessagesNameTheValidForms() {
        assertThatThrownBy(() -> RecordMemberTarget.parse("record-key"))
                .hasMessageContaining("recordKey")
                .hasMessageContaining("recordValue")
                .hasMessageContaining("headersWithKey(<name>)");
        assertThatThrownBy(() -> RecordMemberTarget.parse("nonsense"))
                .hasMessageContaining("recordKey")
                .hasMessageContaining("recordValue")
                .hasMessageContaining("headersWithKey(<name>)");
    }

    @Test
    void wrongArityRejectionIsSpecific() {
        assertThatThrownBy(() -> RecordMemberTarget.parse("recordKey(x)"))
                .hasMessageContaining("recordKey")
                .hasMessageContaining("no argument");
        assertThatThrownBy(() -> RecordMemberTarget.parse("headersWithKey"))
                .hasMessageContaining("headersWithKey")
                .hasMessageContaining("exactly one argument");
    }

    @Test
    void parensInArgumentAreRejected() {
        assertThatThrownBy(() -> RecordMemberTarget.parse("headersWithKey(a(b)"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RecordMemberTarget.parse("headersWithKey(a)b)"))
                .hasMessageContaining("parentheses");
    }

    @Test
    void nullIsRejected() {
        assertThatThrownBy(() -> RecordMemberTarget.parse(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void equalityIsByKindAndHeaderName() {
        assertThat(RecordMemberTarget.parse("recordKey")).isEqualTo(RecordMemberTarget.parse("RECORDKEY"));
        assertThat(RecordMemberTarget.parse("headersWithKey(x)"))
                .isEqualTo(RecordMemberTarget.parse("headersWithKey(x)"))
                .hasSameHashCodeAs(RecordMemberTarget.parse("HEADERSWITHKEY(x)"))
                .isNotEqualTo(RecordMemberTarget.parse("headersWithKey(y)"))
                .isNotEqualTo(RecordMemberTarget.parse("headersWithKey(X)"))
                .isNotEqualTo(RecordMemberTarget.parse("recordKey"));
    }

    @Test
    void keyAndValueTargetsHaveNoHeaderName() {
        assertThat(RecordMemberTarget.parse("recordKey").headerName()).isNull();
        assertThat(RecordMemberTarget.parse("recordValue").headerName()).isNull();
    }
}
