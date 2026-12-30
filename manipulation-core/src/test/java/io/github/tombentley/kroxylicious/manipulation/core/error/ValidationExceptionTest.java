/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ValidationException}: it is a permanent failure, a sibling of — never a kind of —
 * {@link SchemaConformanceException}, it carries a capped, defensive-copy, unmodifiable problem list, and its
 * message is the problems joined.
 */
class ValidationExceptionTest {

    private static final ValidationProblem RULE = new ValidationProblem("card-number-format", "/card/number",
            "card number must be 12-19 digits");
    private static final ValidationProblem OTHER = new ValidationProblem("gb-postcode-format", "/address/postcode",
            "postcode is not a GB format");

    @Test
    void isAPermanentFailure() {
        assertThat(new ValidationException(List.of(RULE)))
                .isInstanceOf(PermanentTransformException.class)
                .isInstanceOf(TransformException.class);
    }

    @Test
    void isNotAConformanceFailure() {
        // The two failure classes are distinct by ruling; a consumer of recordErrors must be able to
        // tell them apart by type check.
        assertThat(new ValidationException(List.of(RULE)))
                .isNotInstanceOf(SchemaConformanceException.class);
        assertThat(new SchemaConformanceException(List.of(RULE)))
                .isNotInstanceOf(ValidationException.class);
    }

    @Test
    void rejectsAnEmptyProblemList() {
        assertThatThrownBy(() -> new ValidationException(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsNullsAndNullElements() {
        assertThatThrownBy(() -> new ValidationException(null)).isInstanceOf(NullPointerException.class);
        List<ValidationProblem> withNull = new ArrayList<>();
        withNull.add(RULE);
        withNull.add(null);
        assertThatThrownBy(() -> new ValidationException(withNull)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void carriesADefensiveCopy() {
        List<ValidationProblem> source = new ArrayList<>();
        source.add(RULE);
        ValidationException failure = new ValidationException(source);
        source.add(OTHER);
        assertThat(failure.problems()).containsExactly(RULE);
        assertThatThrownBy(() -> failure.problems().add(OTHER)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void capsTheListAtTheAbsoluteCeiling() {
        List<ValidationProblem> many = new ArrayList<>();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS + 2; i++) {
            many.add(new ValidationProblem("code" + i, "/" + i, "problem " + i));
        }
        ValidationException failure = new ValidationException(many);
        assertThat(failure.problems()).hasSize(ParseOptions.MAX_PROBLEMS);
        assertThat(failure.problems().get(0).message()).isEqualTo("problem 0");
        assertThat(failure.problems().get(ParseOptions.MAX_PROBLEMS - 1).message())
                .isEqualTo("problem " + (ParseOptions.MAX_PROBLEMS - 1));
    }

    @Test
    void messageIsTheProblemsJoined() {
        ValidationException failure = new ValidationException(List.of(RULE, OTHER));
        assertThat(failure.getMessage()).isEqualTo(
                "card-number-format at /card/number: card number must be 12-19 digits; "
                        + "gb-postcode-format at /address/postcode: postcode is not a GB format");
    }

    @Test
    void survivesSerialisationWithProblemsIntact() throws Exception {
        ValidationException failure = new ValidationException(List.of(RULE, OTHER));
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(out)) {
            oos.writeObject(failure);
        }
        java.io.ByteArrayInputStream in = new java.io.ByteArrayInputStream(out.toByteArray());
        ValidationException revived;
        try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(in)) {
            revived = (ValidationException) ois.readObject();
        }
        assertThat(revived.problems()).containsExactly(RULE, OTHER);
        assertThat(revived.getMessage()).isEqualTo(failure.getMessage());
        assertThat(revived).isInstanceOf(PermanentTransformException.class);
    }
}
