/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ParseOptions}: clamping of {@code maxProblems}, rejection of negatives, and the
 * defensive-copy / unmodifiable contract of {@code formatLimits} (with {@code 0} disabling a limit).
 */
class ParseOptionsTest {

    @Test
    void maxProblemsIsClampedToTheAbsoluteCeiling() {
        assertThat(new ParseOptions(0, Map.of()).maxProblems()).isEqualTo(1);
        assertThat(new ParseOptions(1, Map.of()).maxProblems()).isEqualTo(1);
        assertThat(new ParseOptions(ParseOptions.MAX_PROBLEMS, Map.of()).maxProblems()).isEqualTo(ParseOptions.MAX_PROBLEMS);
        assertThat(new ParseOptions(ParseOptions.MAX_PROBLEMS + 1, Map.of()).maxProblems()).isEqualTo(ParseOptions.MAX_PROBLEMS);
        assertThat(ParseOptions.MAX_PROBLEMS).isEqualTo(10);
    }

    @Test
    void negativeMaxProblemsIsRejected() {
        assertThatThrownBy(() -> new ParseOptions(-1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("-1");
    }

    @Test
    void defaultIsOneProblemAndNoLimits() {
        assertThat(ParseOptions.DEFAULT.maxProblems()).isEqualTo(1);
        assertThat(ParseOptions.DEFAULT.formatLimits()).isEmpty();
        assertThat(ParseOptions.DEFAULT).isEqualTo(new ParseOptions(1, Map.of()));
    }

    @Test
    void formatLimitsAreDefensiveCopied() {
        Map<String, Long> source = new HashMap<>();
        source.put("avro.maxDeclaredItems", 100L);
        ParseOptions options = new ParseOptions(1, source);
        source.put("avro.maxDeclaredItems", 0L);
        source.put("added.after.construction", 1L);
        assertThat(options.formatLimits()).containsExactly(Map.entry("avro.maxDeclaredItems", 100L));
    }

    @Test
    void formatLimitsAreUnmodifiable() {
        ParseOptions options = new ParseOptions(1, Map.of("avro.maxDeclaredItems", 100L));
        assertThatThrownBy(() -> options.formatLimits().put("x", 1L))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void zeroDisablesALimit() {
        ParseOptions options = new ParseOptions(1, Map.of("avro.maxDeclaredItems", 0L));
        assertThat(options.formatLimits()).containsEntry("avro.maxDeclaredItems", 0L);
    }

    @Test
    void negativeLimitValuesAreRejected() {
        assertThatThrownBy(() -> new ParseOptions(1, Map.of("avro.maxDeclaredItems", -1L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("avro.maxDeclaredItems");
    }

    @Test
    void nullMapNullKeysAndNullValuesAreRejected() {
        assertThatThrownBy(() -> new ParseOptions(1, null)).isInstanceOf(NullPointerException.class);
        Map<String, Long> nullKey = new HashMap<>();
        nullKey.put(null, 1L);
        assertThatThrownBy(() -> new ParseOptions(1, nullKey)).isInstanceOf(NullPointerException.class);
        Map<String, Long> nullValue = new HashMap<>();
        nullValue.put("avro.maxDeclaredItems", null);
        assertThatThrownBy(() -> new ParseOptions(1, nullValue)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void emptyKeysAreRejected() {
        assertThatThrownBy(() -> new ParseOptions(1, Map.of("", 1L)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
