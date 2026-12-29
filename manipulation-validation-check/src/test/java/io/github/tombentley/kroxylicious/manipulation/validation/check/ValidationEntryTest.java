/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Config-binding semantics of {@link ValidationEntry}: multiplicity bounds, the sub-check structure
 * (non-empty, pairwise disjoint specifics, at most one catch-all) and the routing rule.
 */
class ValidationEntryTest {

    private static ValidationSubCheck subCheck(Set<CheckKind> kinds, String check, String message) {
        return new ValidationSubCheck(kinds, check, message);
    }

    private static ValidationSubCheck intSubCheck() {
        return subCheck(Set.of(CheckKind.INT), "value > 0", "must be positive");
    }

    private static ValidationEntry entry(long min, Long max) {
        return new ValidationEntry(PathProgram.compile("$.x"), List.of(intSubCheck()), null, min, max);
    }

    @Test
    void codeDefaultsToDomainValidation() {
        assertThat(entry(1, null).code()).isEqualTo(ValidationEntry.DEFAULT_CODE).isEqualTo("domain-validation");
        assertThat(entry(1, null).path()).isEqualTo("$.x");
    }

    @Test
    void explicitCodeIsKept() {
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"),
                List.of(intSubCheck()), "card-number-format", 1, null);
        assertThat(e.code()).isEqualTo("card-number-format");
    }

    @Test
    void checksMustNotBeEmpty() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), List.of(), null, 1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("checks");
    }

    @Test
    void nullChecksRejected() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), null, null, 1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullSubCheckElementRejected() {
        java.util.ArrayList<ValidationSubCheck> checks = new java.util.ArrayList<>();
        checks.add(intSubCheck());
        checks.add(null);
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"), checks, null, 1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void overlappingSpecificSubChecksAreRejected() {
        // [double] admits {DOUBLE, DECIMAL}; [int, double] admits {INT, DOUBLE, DECIMAL} — overlap.
        ValidationSubCheck specific = subCheck(Set.of(CheckKind.DOUBLE), "value >= 0.0", "non-negative");
        ValidationSubCheck wider = subCheck(Set.of(CheckKind.INT, CheckKind.DOUBLE), "value >= 0", "non-negative");
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"),
                List.of(specific, wider), null, 1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("disjoint");
    }

    @Test
    void collapsesMakeDoubleAndDecimalOverlap() {
        // kind: double admits the DECIMAL candidate too, so a separate kind: double sub-check under it collides.
        ValidationSubCheck first = subCheck(Set.of(CheckKind.DOUBLE), "value >= 0.0", "non-negative");
        ValidationSubCheck second = subCheck(Set.of(CheckKind.DOUBLE), "value < 100.0", "under a hundred");
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"),
                List.of(first, second), null, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void disjointSpecificSubChecksAreAccepted() {
        ValidationSubCheck stringSpecific = subCheck(Set.of(CheckKind.STRING), "value.size() > 0", "not blank");
        ValidationSubCheck intSpecific = intSubCheck();
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"),
                List.of(stringSpecific, intSpecific), null, 1, null);
        assertThat(e.checks()).hasSize(2);
    }

    @Test
    void twoCatchAllsAreRejected() {
        ValidationSubCheck first = subCheck(Set.of(CheckKind.ANY), "true", "anything");
        ValidationSubCheck second = subCheck(Set.of(CheckKind.ANY), "false", "nothing");
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"),
                List.of(first, second), null, 1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("any");
    }

    @Test
    void catchAllMayCoexistWithSpecificSubChecks() {
        // Owner ruling 2026-12-23: specific sub-checks win, the catch-all takes the rest.
        ValidationSubCheck stringSpecific = subCheck(Set.of(CheckKind.STRING), "value.size() > 0", "not blank");
        ValidationSubCheck catchAll = subCheck(Set.of(CheckKind.ANY), "true", "unconstrained otherwise");
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"),
                List.of(stringSpecific, catchAll), null, 1, null);
        assertThat(e.hasAnyCatchAll()).isTrue();
    }

    @Test
    void listValuedAnyCollapsesToTheCatchAll() {
        ValidationSubCheck collapsed = subCheck(Set.of(CheckKind.INT, CheckKind.ANY), "true", "unconstrained");
        assertThat(collapsed.kinds()).containsExactly(CheckKind.ANY);
        assertThat(collapsed.isCatchAll()).isTrue();
    }

    @Test
    void routeSpecificWinsOverCatchAll() {
        ValidationSubCheck stringSpecific = subCheck(Set.of(CheckKind.STRING), "true", "string rule");
        ValidationSubCheck catchAll = subCheck(Set.of(CheckKind.ANY), "true", "anything else");
        ValidationSubCheck intSpecific = intSubCheck();
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"),
                List.of(stringSpecific, catchAll, intSpecific), null, 1, null);
        // disjoint: stringSpecific {STRING}, intSpecific {INT}, catchAll yields — disjointness holds.
        assertThat(e.route(PositionSignature.STRING)).isSameAs(stringSpecific);
        assertThat(e.route(PositionSignature.INT)).isSameAs(intSpecific);
        assertThat(e.route(PositionSignature.BOOL)).isSameAs(catchAll);
        assertThat(e.route(PositionSignature.DECIMAL)).isSameAs(catchAll); // double collapses onto the catch-all
        // the catch-all's own admission is full; UNTYPED routes nowhere (never a position signature)
        assertThat(e.route(PositionSignature.NULL)).isSameAs(catchAll);
    }

    @Test
    void routeReturnsNullWhenNothingAdmitsAndNoCatchAll() {
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"), List.of(intSubCheck()), null, 1, null);
        assertThat(e.route(PositionSignature.STRING)).isNull();
        assertThat(e.route(PositionSignature.INT)).isSameAs(e.checks().get(0));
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
    void blankCodeRejected() {
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"),
                List.of(intSubCheck()), "  ", 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("code");
    }

    @Test
    void overlongCodeRejected() {
        String code = "c".repeat(ValidationEntry.MAX_CODE_LENGTH + 1);
        assertThatThrownBy(() -> new ValidationEntry(PathProgram.compile("$.x"),
                List.of(intSubCheck()), code, 1, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("code");
        // exactly at the bound is fine
        String atBound = "c".repeat(ValidationEntry.MAX_CODE_LENGTH);
        assertThat(new ValidationEntry(PathProgram.compile("$.x"), List.of(intSubCheck()), atBound, 1, null).code())
                .isEqualTo(atBound);
    }
}
