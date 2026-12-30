/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The cardinality/check co-evaluation rule, exercised the way a format plugin will exercise it per member:
 * counting matches in the walk, a cardinality failure when the count violates the entry, the check skipped
 * exactly when the minimum-cardinality rule fired, and every matched element checked when only the maximum
 * rule fired. One cardinality problem per entry — minimum and maximum cannot co-fire.
 */
class CoEvaluationTest {

    private static ValidationEntry entry(String path, String code, long minMatches, Long maxMatches) {
        return new ValidationEntry(PathProgram.compile(path),
                List.of(new ValidationSubCheck(Set.of(CheckKind.INT), "value > 5", "must be greater than 5")),
                code, minMatches, maxMatches);
    }

    private static CheckContext ctx(String locator, int value, CheckValue document) {
        return new CheckContext(locator, "position", new CheckValue.Int(value), document);
    }

    private static CheckValue document() {
        return new CheckValue.Map(Map.of());
    }

    /**
     * The orchestration a format plugin performs — one member, one entry, a known match list.
     */
    private static List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> overMember(
                                                                                                                  CompiledValidation compiled,
                                                                                                                  List<Integer> matchedValues) {
        ValidationEntry entry = compiled.entry();
        ProblemCollector collector = new ProblemCollector();
        long count = matchedValues.size();
        if (compiled.cardinalityFailed(count)) {
            collector.addCardinalityFailure(entry);
        }
        if (compiled.checkDue(count)) {
            for (int i = 0; i < matchedValues.size() && !collector.isFull(); i++) {
                CheckContext context = ctx("/x" + i, matchedValues.get(i), document());
                ValidationSubCheck subCheck = compiled.route(context.value());
                CheckOutcome outcome = compiled.evaluate(context);
                if (outcome instanceof CheckOutcome.Fail) {
                    collector.addCheckFailure(entry, subCheck, "/x" + i);
                }
            }
        }
        return collector.problems();
    }

    private static CompiledValidation intEntry(ValidationEntry entry) {
        return CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP);
    }

    @Test
    void minMatchesOneRejectsAnAbsentRequiredPositionWithoutChecking() {
        CompiledValidation compiled = intEntry(entry("$.card.number", "card-number-format", 1, null));
        List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> problems = overMember(compiled, List.of());
        assertThat(problems).singleElement().satisfies(p -> {
            assertThat(p.code()).isEqualTo("card-number-format");
            assertThat(p.locator()).isEmpty();
            assertThat(p.message()).isEqualTo("must be greater than 5");
        });
    }

    @Test
    void minMatchesZeroAcceptsAbsenceAndChecksNothing() {
        CompiledValidation compiled = intEntry(entry("$.nickname", "nickname-rule", 0, null));
        assertThat(overMember(compiled, List.of())).isEmpty();
    }

    @Test
    void minMatchesZeroChecksTheValueWhenPresent() {
        CompiledValidation compiled = intEntry(entry("$.nickname", "nickname-rule", 0, null));
        List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> problems = overMember(compiled, List.of(3));
        assertThat(problems).singleElement().satisfies(p -> {
            assertThat(p.code()).isEqualTo("nickname-rule");
            assertThat(p.locator()).isEqualTo("/x0");
        });
    }

    @Test
    void maxMatchesRejectsExcessMatchesButStillChecksEachElement() {
        CompiledValidation compiled = intEntry(entry("$.phones", "too-many-phones", 0, 2L));
        List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> problems = overMember(compiled, List.of(1, 7, 3)); // three matches, two failing the check, max 2
        // one cardinality problem + two check failures, cardinality first
        assertThat(problems).extracting(p -> p.locator() + "|" + p.code())
                .containsExactly("|too-many-phones", "/x0|too-many-phones", "/x2|too-many-phones");
    }

    @Test
    void maxMatchesZeroAssertsAbsenceAndFailsOnAnyMatch() {
        CompiledValidation compiled = intEntry(entry("$.fax", "no-fax", 0, 0L));
        assertThat(overMember(compiled, List.of())).isEmpty();
        List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> problems = overMember(compiled, List.of(1)); // one match, failing the check too
        assertThat(problems).hasSize(2);
        assertThat(problems.get(0).locator()).isEmpty(); // cardinality first
        assertThat(problems.get(1).locator()).isEqualTo("/x0");
    }

    @Test
    void minFailureSkipsTheCheckNoDoubleReport() {
        CompiledValidation compiled = intEntry(entry("$.a", "code-a", 2, null));
        List<io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem> problems = overMember(compiled, List.of(1)); // one match, min two, value failing
        assertThat(problems).singleElement().satisfies(p -> assertThat(p.locator()).isEmpty());
    }

    @Test
    void combinedMinAndMaxCoFireAtMostOneCardinalityProblem() {
        ValidationEntry e = entry("$.a", "code-a", 1, 2L);
        // min < max, so both cannot fire; count 3 violates only max: exactly one cardinality problem
        CompiledValidation compiled = intEntry(e);
        assertThat(overMember(compiled, List.of(9, 9, 9)))
                .filteredOn(p -> p.locator().isEmpty())
                .hasSize(1);
        // count 0 violates only min: exactly one cardinality problem
        assertThat(overMember(compiled, List.of()))
                .filteredOn(p -> p.locator().isEmpty())
                .hasSize(1);
    }
}
