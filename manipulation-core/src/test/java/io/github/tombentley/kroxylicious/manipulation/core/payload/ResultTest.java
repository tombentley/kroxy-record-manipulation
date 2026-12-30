/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link Result}: the sealed cases, their contracts, and exhaustive matching.
 */
class ResultTest {

    private static final ValidationProblem PROBLEM = new ValidationProblem("parse", "/", "root is not an object");

    @Test
    void valueRejectsANullRoot() {
        assertThatThrownBy(() -> new Result.Value<Object>(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Result.value(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void valueIsIdentityComparedAtThePayloadLevel() {
        Payload member = Payload.Empty.INSTANCE;
        Result<Payload> result = Result.value(member);
        assertThat(result).isInstanceOf(Result.Value.class);
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void problemsRejectsANullList() {
        assertThatThrownBy(() -> new Result.Problems<Object>(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Result.problems(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void problemsRejectsAnEmptyList() {
        assertThatThrownBy(() -> new Result.Problems<Object>(List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Result.problems(List.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void problemsRejectsNullElements() {
        List<ValidationProblem> withNull = new ArrayList<>();
        withNull.add(PROBLEM);
        withNull.add(null);
        assertThatThrownBy(() -> new Result.Problems<>(withNull)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void problemsCapTheListAtTheAbsoluteCeiling() {
        List<ValidationProblem> many = new ArrayList<>();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS + 2; i++) {
            many.add(new ValidationProblem("code" + i, "/" + i, "problem " + i));
        }
        Result.Problems<Object> problems = new Result.Problems<>(many);
        assertThat(problems.problems()).hasSize(ParseOptions.MAX_PROBLEMS);
        // The cap keeps the first in encounter order.
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS; i++) {
            assertThat(problems.problems().get(i).message()).isEqualTo("problem " + i);
        }
    }

    @Test
    void problemsDefensiveCopiesTheList() {
        List<ValidationProblem> source = new ArrayList<>();
        source.add(PROBLEM);
        Result.Problems<Object> problems = new Result.Problems<>(source);
        source.clear();
        assertThat(problems.problems()).containsExactly(PROBLEM);
        assertThatThrownBy(() -> problems.problems().add(PROBLEM)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void clearIsASharedSingleton() {
        Result.Clear<Payload> clear = Result.clear();
        assertThat(clear).isSameAs(Result.Clear.INSTANCE);
        assertThat(Result.clear()).isSameAs(clear);
    }

    @Test
    void clearIsNotAnError() {
        // Clear maps to a member removal, never to a failure: the SPI marks it as a plain result case, distinct
        // from Problems, and this test pins that it is its own case and not a subclassing shortcut.
        assertThat(Result.clear()).isNotInstanceOf(Result.Problems.class);
        assertThat(Result.clear()).isNotInstanceOf(Result.Value.class);
    }

    @Test
    void exhaustiveMatchOverTheSealedCases() {
        Result<Payload> value = Result.value(Payload.Empty.INSTANCE);
        Result<Payload> problems = Result.problems(List.of(PROBLEM));
        Result<Payload> clear = Result.clear();
        assertThat(describe(value)).isEqualTo("value");
        assertThat(describe(problems)).isEqualTo("problems");
        assertThat(describe(clear)).isEqualTo("clear");
    }

    @Test
    void valueToStringDoesNotPrintPayloadContent() {
        Result<String> result = Result.value("s3cret-payload-content");
        assertThat(result.toString()).doesNotContain("s3cret-payload-content");
    }

    @Test
    void problemsToStringListsTheProblems() {
        Result<Payload> result = Result.problems(List.of(PROBLEM));
        assertThat(result.toString()).contains("parse").contains("root is not an object");
    }

    private static String describe(Result<Payload> result) {
        return switch (result) {
            case Result.Value<Payload> v -> "value";
            case Result.Problems<Payload> p -> "problems";
            case Result.Clear<Payload> c -> "clear";
        };
    }
}
