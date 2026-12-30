/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ProblemCollector}: ordering (cardinality first, configuration order within each class), the
 * {@code ParseOptions.MAX_PROBLEMS} cap, the empty-collector case, and that the entry's static message and
 * code flow verbatim into problems.
 */
class ProblemCollectorTest {

    private static ValidationSubCheck subCheck(String path) {
        return new ValidationSubCheck(Set.of(CheckKind.INT), "value > 0", "the static message for " + path);
    }

    private static ValidationEntry entry(String path, String code, long minMatches, Long maxMatches) {
        return new ValidationEntry(PathProgram.compile(path), List.of(subCheck(path)),
                code, minMatches, maxMatches);
    }

    private static ValidationEntry entry(String path, String code) {
        return entry(path, code, 1, null);
    }

    @Test
    void emptyCollectorYieldsNoProblems() {
        assertThat(new ProblemCollector().problems()).isEmpty();
        assertThat(new ProblemCollector().isFull()).isFalse();
    }

    @Test
    void cardinalityProblemsCarryLocatorEmptyString() {
        ProblemCollector collector = new ProblemCollector();
        collector.addCardinalityFailure(entry("$.phones", "too-many-phones", 0, 6L));
        assertThat(collector.problems()).singleElement().satisfies(p -> {
            assertThat(p.locator()).isEmpty();
            assertThat(p.code()).isEqualTo("too-many-phones");
            assertThat(p.message()).isEqualTo("the static message for $.phones");
        });
    }

    @Test
    void onlyOneCardinalityProblemPerEntryPerMemberIsExpectedByCallers() {
        // The collector does not dedupe — callers add at most one per entry per member. This pins the
        // contract that ordering is insertion order.
        ProblemCollector collector = new ProblemCollector();
        ValidationEntry a = entry("$.a", "a-code");
        collector.addCardinalityFailure(a);
        collector.addCardinalityFailure(a);
        assertThat(collector.problems()).hasSize(2);
    }

    @Test
    void cardinalityProblemsAreEmittedBeforeCheckFailures() {
        ProblemCollector collector = new ProblemCollector();
        ValidationEntry checkFirst = entry("$.z", "z-code");
        collector.addCheckFailure(checkFirst, checkFirst.checks().get(0), "/z");
        ValidationEntry cardinalitySecond = entry("$.a", "a-code");
        collector.addCardinalityFailure(cardinalitySecond);

        List<ValidationProblem> problems = collector.problems();
        assertThat(problems).extracting(ValidationProblem::code).containsExactly("a-code", "z-code");
    }

    @Test
    void configurationOrderIsPreservedWithinEachClass() {
        ProblemCollector collector = new ProblemCollector();
        collector.addCheckFailure(entry("$.b", "b"), subCheck("$.b"), "/b");
        collector.addCheckFailure(entry("$.a", "a"), subCheck("$.a"), "/a");
        collector.addCardinalityFailure(entry("$.d", "d"));
        collector.addCardinalityFailure(entry("$.c", "c"));
        assertThat(collector.problems()).extracting(ValidationProblem::code)
                .containsExactly("d", "c", "b", "a");
    }

    @Test
    void problemsAreCappedAtTheAbsoluteCeiling() {
        ProblemCollector collector = new ProblemCollector();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS + 5; i++) {
            collector.addCheckFailure(entry("$.x", "code" + i), subCheck("$.x"), "/x" + i);
        }
        List<ValidationProblem> problems = collector.problems();
        assertThat(problems).hasSize(ParseOptions.MAX_PROBLEMS);
        assertThat(problems).extracting(ValidationProblem::code)
                .containsExactly("code0", "code1", "code2", "code3", "code4",
                        "code5", "code6", "code7", "code8", "code9");
        assertThat(collector.isFull()).isTrue();
    }

    @Test
    void cardinalityProblemsFillTheCapBeforeCheckFailures() {
        ProblemCollector collector = new ProblemCollector();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS; i++) {
            collector.addCardinalityFailure(entry("$.c" + i, "card" + i));
        }
        collector.addCheckFailure(entry("$.x", "check"), subCheck("$.x"), "/x");
        List<ValidationProblem> problems = collector.problems();
        assertThat(problems).hasSize(ParseOptions.MAX_PROBLEMS);
        assertThat(problems).extracting(ValidationProblem::code)
                .contains("card0", "card9")
                .doesNotContain("check");
    }

    @Test
    void additionsBeyondTheCapAreDroppedAndReportFalse() {
        ProblemCollector collector = new ProblemCollector();
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS; i++) {
            assertThat(collector.addCheckFailure(entry("$.x", "code" + i), subCheck("$.x"), "/x" + i)).isTrue();
        }
        assertThat(collector.addCheckFailure(entry("$.x", "overflow"), subCheck("$.x"), "/overflow")).isFalse();
        assertThat(collector.addCardinalityFailure(entry("$.x", "overflow-card"))).isFalse();
        assertThat(collector.problems()).hasSize(ParseOptions.MAX_PROBLEMS);
    }

    @Test
    void locatorIsBoundedAndEscapedByTheSink() {
        String hostile = "/a\nb\u0000" + "x".repeat(500);
        ProblemCollector collector = new ProblemCollector();
        collector.addCheckFailure(entry("$.x", "code"), subCheck("$.x"), hostile);
        ValidationProblem problem = collector.problems().get(0);
        assertThat(problem.locator().length()).isLessThanOrEqualTo(256);
        assertThat(problem.locator()).doesNotContain("\n").doesNotContain("\u0000");
        assertThat(problem.message()).doesNotContain("\n");
    }

    @Test
    void overlongLocatorIsTruncatedWithEllipsis() {
        ProblemCollector collector = new ProblemCollector();
        collector.addCheckFailure(entry("$.x", "code"), subCheck("$.x"), "/" + "y".repeat(1000));
        ValidationProblem problem = collector.problems().get(0);
        assertThat(problem.locator()).endsWith("…");
    }

    @Test
    void staticMessageFlowsVerbatimEvenWithHostileLocator() {
        ValidationSubCheck sc = new ValidationSubCheck(Set.of(CheckKind.INT), "value > 0",
                "keep me verbatim $100%");
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"), List.of(sc),
                "code", 1, null);
        ProblemCollector collector = new ProblemCollector();
        collector.addCheckFailure(e, sc, "/locator\\u0000with injections\n");
        assertThat(collector.problems().get(0).message()).isEqualTo("keep me verbatim $100%");
    }

    @Test
    void maxProblemsMayBeClamped() {
        ProblemCollector one = new ProblemCollector(1);
        assertThat(one.problems()).isEmpty();
        one.addCheckFailure(entry("$.x", "a"), subCheck("$.x"), "/a");
        assertThat(one.addCheckFailure(entry("$.y", "b"), subCheck("$.y"), "/b")).isFalse();
        ProblemCollector huge = new ProblemCollector(1000);
        for (int i = 0; i < ParseOptions.MAX_PROBLEMS; i++) {
            huge.addCheckFailure(entry("$.x", "code" + i), subCheck("$.x"), "/x" + i);
        }
        assertThat(huge.addCheckFailure(entry("$.y", "overflow"), subCheck("$.y"), "/y")).isFalse();
        ProblemCollector zero = new ProblemCollector(0);
        zero.addCheckFailure(entry("$.x", "a"), subCheck("$.x"), "/a");
        assertThat(zero.problems()).hasSize(1); // 0 clamps to 1
    }

    @Test
    void negativeMaxProblemsRejected() {
        assertThatThrownBy(() -> new ProblemCollector(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullEntryAndLocatorRejected() {
        ProblemCollector collector = new ProblemCollector();
        assertThatThrownBy(() -> collector.addCheckFailure(null, subCheck("$.x"), "/x")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> collector.addCheckFailure(entry("$.x", "a"), null, "/x")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> collector.addCheckFailure(entry("$.x", "a"), subCheck("$.x"), null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> collector.addCardinalityFailure(null)).isInstanceOf(NullPointerException.class);
    }
}
