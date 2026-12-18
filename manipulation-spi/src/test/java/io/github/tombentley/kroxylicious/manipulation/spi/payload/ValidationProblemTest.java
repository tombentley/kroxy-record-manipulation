/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ValidationProblem}: null rejection. (The bounds — truncation and control-character escaping —
 * are added by the payload-validation vocabulary plan and covered there.)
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
}
