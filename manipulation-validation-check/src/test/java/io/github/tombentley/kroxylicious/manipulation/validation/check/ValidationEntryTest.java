/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Config-binding semantics of {@link ValidationEntry}: multiplicity bounds, the source cap, the code and
 * message rules.
 */
class ValidationEntryTest {

    private static ValidationEntry entry(long min, Long max) {
        return new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "must be positive", null, min, max);
    }

    @Test
    void codeDefaultsToDomainValidation() {
        assertThat(entry(1, null).code()).isEqualTo(ValidationEntry.DEFAULT_CODE).isEqualTo("domain-validation");
        assertThat(entry(1, null).path()).isEqualTo("$.x");
    }

    @Test
    void explicitCodeIsKept() {
        assertThat(new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "m", "card-number-format", 1, null).code())
                .isEqualTo("card-number-format");
    }

    @Test
    void minMatchesZeroIsALegalWhenPresent() {
        assertThat(entry(0, null).cardinalityFailed(0)).isFalse();
        // checkDue is count >= minMatches — true here; the evaluation loop simply has no matches to examine.
        assertThat(entry(0, null).checkDue(0)).isTrue();
        assertThat(entry(0, null).checkDue(1)).isTrue();
    }

    @Test
    void minMatchesOneRequiresPresence() {
        assertThat(entry(1, null).cardinalityFailed(0)).isTrue();
        assertThat(entry(1, null).checkDue(0)).isFalse();
        assertThat(entry(1, null).cardinalityFailed(1)).isFalse();
        assertThat(entry(1, null).checkDue(1)).isTrue();
    }

    @Test
    void maxMatchesBoundsTheMatchSet() {
        assertThat(entry(0, 6L).cardinalityFailed(6)).isFalse();
        assertThat(entry(0, 6L).cardinalityFailed(7)).isTrue();
        assertThat(entry(1, 6L).cardinalityFailed(0)).isTrue(); // below min
        assertThat(entry(1, 6L).cardinalityFailed(7)).isTrue(); // above max
        assertThat(entry(1, 6L).cardinalityFailed(3)).isFalse();
    }

    @Test
    void maxMatchesZeroAssertsAbsence() {
        assertThat(entry(0, 0L).cardinalityFailed(0)).isFalse();
        assertThat(entry(0, 0L).cardinalityFailed(1)).isTrue();
    }

    @Test
    void minMatchesIsRequiredAndNotDefaulted() {
        // minMatches is a primitive long parameter: omitting it is a compile error for Java callers and a
        // binding failure in the config layer. There is nothing to test here beyond the type — recorded deliberately.
        assertThat(ValidationEntry.class.getRecordComponents())
                .anyMatch(c -> c.getName().equals("minMatches") && c.getType() == long.class);
    }

    @Test
    void negativeMinMatchesRejected() {
        assertThatThrownBy(() -> entry(-1, null)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minMatches");
    }

    @Test
    void minGreaterThanMaxRejected() {
        assertThatThrownBy(() -> entry(2, 1L)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxMatches");
    }

    @Test
    void negativeMaxMatchesRejectedAsLessThanMin() {
        assertThatThrownBy(() -> entry(0, -1L)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxMatches");
    }

    @Test
    void blankCheckRejected() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), "   ", "m", null, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("check");
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), "", "m", null, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void blankMessageRejected() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), "value > 0", " ", null, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("message");
    }

    @Test
    void blankCodeRejected() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "m", "  ", 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("code");
    }

    @Test
    void overlongCodeRejected() {
        String code = "c".repeat(ValidationEntry.MAX_CODE_LENGTH + 1);
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "m", code, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("code");
        // exactly at the bound is fine
        String atBound = "c".repeat(ValidationEntry.MAX_CODE_LENGTH);
        assertThat(new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "m", atBound, 1, null).code())
                .isEqualTo(atBound);
    }

    @Test
    void checkSourceCapIsEnforcedInUtf8Bytes() {
        String ascii = "1".repeat(ValidationEntry.MAX_CHECK_SOURCE_BYTES);
        assertThat(new ValidationEntry(PathProgram.compile("$.x"), ascii, "m", null, 1, null).check())
                .isEqualTo(ascii);
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), ascii + "1", "m", null, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source cap");
        // Multibyte: 2-byte code points count double against the cap even when the UTF-16 length is smaller.
        String twoByte = "é".repeat(ValidationEntry.MAX_CHECK_SOURCE_BYTES / 2 + 1); // 2 * (2048 + 1) bytes
        assertThat(twoByte.length()).isLessThan(ValidationEntry.MAX_CHECK_SOURCE_BYTES);
        assertThat(twoByte.getBytes(StandardCharsets.UTF_8).length).isGreaterThan(ValidationEntry.MAX_CHECK_SOURCE_BYTES);
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), twoByte, "m", null, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source cap");
    }
}
