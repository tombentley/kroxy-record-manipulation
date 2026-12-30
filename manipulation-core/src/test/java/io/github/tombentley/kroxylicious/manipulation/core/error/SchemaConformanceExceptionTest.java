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
 * Tests for {@link SchemaConformanceException}: it is a permanent failure, it carries a capped,
 * defensive-copy, unmodifiable problem list, and its message is the problems joined.
 */
class SchemaConformanceExceptionTest {

    private static final ValidationProblem PARSE = new ValidationProblem("parse", "/", "root is not an object");
    private static final ValidationProblem TYPE = new ValidationProblem("type", "/properties/name", "must be a string");

    @Test
    void isAPermanentFailure() {
        assertThat(new SchemaConformanceException(List.of(PARSE)))
                .isInstanceOf(PermanentTransformException.class)
                .isInstanceOf(TransformException.class);
    }

    @Test
    void rejectsAnEmptyProblemList() {
        assertThatThrownBy(() -> new SchemaConformanceException(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsNullsAndNullElements() {
        assertThatThrownBy(() -> new SchemaConformanceException(null)).isInstanceOf(NullPointerException.class);
        List<ValidationProblem> withNull = new ArrayList<>();
        withNull.add(PARSE);
        withNull.add(null);
        assertThatThrownBy(() -> new SchemaConformanceException(withNull)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void carriesADefensiveCopy() {
        List<ValidationProblem> source = new ArrayList<>();
        source.add(PARSE);
        SchemaConformanceException failure = new SchemaConformanceException(source);
        source.add(TYPE);
        assertThat(failure.problems()).containsExactly(PARSE);
        assertThatThrownBy(() -> failure.problems().add(TYPE)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void capsTheListAtTheAbsoluteCeiling() {
        List<ValidationProblem> many = new ArrayList<>();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS + 2; i++) {
            many.add(new ValidationProblem("code" + i, "/" + i, "problem " + i));
        }
        SchemaConformanceException failure = new SchemaConformanceException(many);
        assertThat(failure.problems()).hasSize(ParseOptions.MAX_PROBLEMS);
        assertThat(failure.problems().get(0).message()).isEqualTo("problem 0");
        assertThat(failure.problems().get(ParseOptions.MAX_PROBLEMS - 1).message()).isEqualTo("problem " + (ParseOptions.MAX_PROBLEMS - 1));
    }

    @Test
    void messageIsTheProblemsJoined() {
        SchemaConformanceException failure = new SchemaConformanceException(List.of(PARSE, TYPE));
        assertThat(failure.getMessage()).isEqualTo(
                "parse at /: root is not an object; type at /properties/name: must be a string");
    }

    @Test
    void survivesSerialisationWithProblemsIntact() throws Exception {
        SchemaConformanceException failure = new SchemaConformanceException(List.of(PARSE, TYPE));
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(out)) {
            oos.writeObject(failure);
        }
        java.io.ByteArrayInputStream in = new java.io.ByteArrayInputStream(out.toByteArray());
        SchemaConformanceException revived;
        try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(in)) {
            revived = (SchemaConformanceException) ois.readObject();
        }
        assertThat(revived.problems()).containsExactly(PARSE, TYPE);
        assertThat(revived.getMessage()).isEqualTo(failure.getMessage());
        assertThat(revived).isInstanceOf(PermanentTransformException.class);
    }
}
