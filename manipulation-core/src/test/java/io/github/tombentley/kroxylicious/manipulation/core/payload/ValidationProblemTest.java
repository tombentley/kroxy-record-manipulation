/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ValidationProblem}: null rejection, control-character escaping, and per-component
 * truncation (64 / 256 / 512, trailing {@code …}) without splitting an escape sequence or surrogate pair.
 */
class ValidationProblemTest {

    @Test
    void rejectsNulls() {
        assertThatThrownBy(() -> new ValidationProblem(null, "/", "message")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ValidationProblem("code", null, "message")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ValidationProblem("code", "/", null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void keepsComponents() {
        ValidationProblem problem = new ValidationProblem("parse", "/", "root is not an object");
        assertThat(problem.code()).isEqualTo("parse");
        assertThat(problem.locator()).isEqualTo("/");
        assertThat(problem.message()).isEqualTo("root is not an object");
    }

    @Test
    void keepsEmptyComponents() {
        ValidationProblem problem = new ValidationProblem("", "", "");
        assertThat(problem.code()).isEmpty();
        assertThat(problem.locator()).isEmpty();
        assertThat(problem.message()).isEmpty();
    }

    @Test
    void escapesControlCharactersAsLowercaseUHex() {
        ValidationProblem problem = new ValidationProblem("parse", "/", "line1\r\nline2\u0000\ttab\u007f\u0085");
        assertThat(problem.message()).isEqualTo("line1\\u000d\\u000aline2\\u0000\\u0009tab\\u007f\\u0085");
    }

    @Test
    void leavesPrintableAndNonBmpCharactersAlone() {
        ValidationProblem problem = new ValidationProblem("parse", "/", "naïve café €𝄞");
        assertThat(problem.message()).isEqualTo("naïve café €𝄞");
    }

    @Test
    void truncatesCodeToSixtyFourWithEllipsis() {
        ValidationProblem problem = new ValidationProblem("a".repeat(100), "/", "m");
        assertThat(problem.code()).isEqualTo("a".repeat(63) + "…");
        assertThat(problem.code()).hasSize(64);
    }

    @Test
    void truncatesLocatorToTwoHundredFiftySixWithEllipsis() {
        ValidationProblem problem = new ValidationProblem("parse", "/" + "x".repeat(400), "m");
        assertThat(problem.locator()).isEqualTo("/" + "x".repeat(254) + "…");
        assertThat(problem.locator()).hasSize(256);
    }

    @Test
    void truncatesMessageToFiveHundredTwelveWithEllipsis() {
        ValidationProblem problem = new ValidationProblem("parse", "/", "m".repeat(600));
        assertThat(problem.message()).isEqualTo("m".repeat(511) + "…");
        assertThat(problem.message()).hasSize(512);
    }

    @Test
    void componentsAtTheBoundAreNotTruncated() {
        ValidationProblem problem = new ValidationProblem("a".repeat(64), "/" + "x".repeat(255), "m".repeat(512));
        assertThat(problem.code()).isEqualTo("a".repeat(64));
        assertThat(problem.locator()).isEqualTo("/" + "x".repeat(255));
        assertThat(problem.message()).isEqualTo("m".repeat(512));
    }

    @Test
    void truncationIsEscapeAwareAndNeverSplitsAnEscapeSequence() {
        // 507 code units of 'a', then a CR (6 escape units): the escape does not fit in 511, so the cut lands before it.
        ValidationProblem problem = new ValidationProblem("parse", "/", "a".repeat(507) + "\r" + "b".repeat(50));
        assertThat(problem.message()).isEqualTo("a".repeat(507) + "…");
    }

    @Test
    void truncationNeverSplitsASurrogatePair() {
        // 63 code units of 'x', then U+1D11E (2 UTF-16 units): the pair does not fit in 63, so the cut lands before it.
        ValidationProblem code = new ValidationProblem("x".repeat(63) + "𝄞", "/", "m");
        assertThat(code.code()).isEqualTo("x".repeat(63) + "…");
        // 255 code units of 'x', then U+1D11E: same rule at the locator bound.
        ValidationProblem locator = new ValidationProblem("parse", "x".repeat(255) + "𝄞", "m");
        assertThat(locator.locator()).isEqualTo("x".repeat(255) + "…");
        assertThat(locator.locator()).doesNotContain("\uD834"); // a lone high surrogate would show up here
    }

    @Test
    void escapedControlCharactersCountTowardsTheBound() {
        // 100 control chars, each escaping to 6 units: the escaped form (600) overruns 512, and the cut
        // must land on a 6-unit boundary rather than inside the final escape.
        ValidationProblem problem = new ValidationProblem("parse", "/", "\r".repeat(100));
        assertThat(problem.message()).hasSizeLessThanOrEqualTo(512);
        assertThat(problem.message()).endsWith("…");
        assertThat(problem.message()).endsWith("u000d…"); // a whole trailing escape, never a partial one
    }
}
