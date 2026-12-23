/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CompiledValidation}: the untyped and typed shapes, zero-candidate poisoning, per-signature dispatch,
 * exhaustiveness (uncovered candidates and unreachable sub-checks, both reported in one pass), the
 * {@code kind: any} catch-all and its warning hook, and routing discipline.
 */
class CompiledValidationTest {

    private static ValidationSubCheck subCheck(Set<CheckKind> kinds, String check, String message) {
        return new ValidationSubCheck(kinds, check, message);
    }

    private static ValidationSubCheck intSubCheck(String check) {
        return subCheck(Set.of(CheckKind.INT), check, "static message");
    }

    private static ValidationSubCheck stringSubCheck(String check) {
        return subCheck(Set.of(CheckKind.STRING), check, "static message");
    }

    private static ValidationEntry entry(String path, ValidationSubCheck... checks) {
        return new ValidationEntry(PathProgram.compile(path), List.of(checks), "test-code", 1, null);
    }

    private static CheckContext ctx(CheckValue value) {
        return new CheckContext("/x", "position", value, new CheckValue.Map(Map.of()));
    }

    @Test
    void untypedCompilesOncePerSubCheckAndRoutesByNodeClass() {
        ValidationEntry entry = entry("$.x",
                stringSubCheck("value == '42'"),
                intSubCheck("value == 42"));
        CompiledValidation compiled = CompiledValidation.untyped(entry);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("42")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(42)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("4")))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(4)))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void untypedNodeClassNoSubCheckAdmitsIsSkippedSilently() {
        // JSON ruling (ADR 0026 §Decision.8): a matched node whose class no sub-check admits is skipped
        // silently — never checked, never a problem. minMatches remains the only hard presence guard.
        ValidationEntry entry = entry("$.x", stringSubCheck("false"));
        CompiledValidation compiled = CompiledValidation.untyped(entry);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(7)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(CheckValue.Null.INSTANCE))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Map(Map.of())))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("7")))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void untypedReportsEveryFailingSubCheckInOnePass() {
        ValidationEntry entry = entry("$.x",
                intSubCheck("value > "),
                stringSubCheck("value.matches("));
        try {
            CompiledValidation.untyped(entry);
            throw new AssertionError("expected CheckCompileException");
        }
        catch (CheckCompileException e) {
            assertThat(e.issues()).anyMatch(i -> i.contains("index 0"))
                    .anyMatch(i -> i.contains("index 1"));
        }
    }

    @Test
    void typedCompilesPerCandidateSignature() {
        ValidationEntry entry = entry("$.x", intSubCheck("value > 10"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.INT),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(11)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(9)))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void typedCompilesOpenEnumDualMaterialisationAsOneSubCheck() {
        // An open enum admits both string and int; one sub-check with kinds [string, int] whose predicate is
        // type-correct on both materialisations covers it (ADR 0026; the dual-type warning idiom is withdrawn).
        ValidationSubCheck openEnum = subCheck(Set.of(CheckKind.STRING, CheckKind.INT),
                "string(value).matches('^[0-9]+$')", "enum must materialise as digits");
        ValidationEntry entry = entry("$.x", openEnum);
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.STRING, PositionSignature.INT),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("12")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(12)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("BETA")))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(-1)))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void zeroCandidatesPoisonsTheArtifactWhateverTheMultiplicity() {
        ValidationEntry whenPresent = new ValidationEntry(PathProgram.compile("$.nope"),
                List.of(intSubCheck("value > 0")), "my-code", 0, null); // minMatches: 0 — when-present, still poisoned
        assertThatThrownBy(() -> CompiledValidation.typed(whenPresent, EnumSet.noneOf(PositionSignature.class),
                PositionSignature.MAP))
                .isInstanceOfSatisfying(ZeroCandidatePositionsException.class, e -> {
                    assertThat(e.path()).isEqualTo("$.nope");
                    assertThat(e.code()).isEqualTo("my-code");
                });
    }

    @Test
    void uncoveredCandidateIsAConfigurationFailureNamingTheSignature() {
        ValidationEntry entry = entry("$.x", stringSubCheck("value == 'x'"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .hasMessageContaining("INT");
    }

    @Test
    void unreachableSubCheckIsAConfigurationFailureNamingTheIndex() {
        // kind: null against a bare int field — the sub-check can never fire.
        ValidationEntry entry = entry("$.x",
                intSubCheck("value > 0"),
                subCheck(Set.of(CheckKind.NULL), "true", "must not be null"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .satisfies(e -> assertThat(((CheckCompileException) e).issues())
                        .anyMatch(i -> i.contains("index 1") && i.contains("null")));
    }

    @Test
    void uncoveredCandidateAndUnreachableSubCheckAreReportedInOnePass() {
        // Two failure classes at once: INT is uncovered; the string sub-check is unreachable. One report.
        ValidationEntry entry = entry("$.x",
                stringSubCheck("value == 'x'"),
                subCheck(Set.of(CheckKind.NULL), "true", "must not be null"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .satisfies(e -> {
                    List<String> issues = ((CheckCompileException) e).issues();
                    assertThat(issues).anyMatch(i -> i.contains("INT") && i.contains("admitted by no sub-check"));
                    assertThat(issues).anyMatch(i -> i.contains("index 0") && i.contains("no candidate"));
                    assertThat(issues).anyMatch(i -> i.contains("index 1") && i.contains("no candidate"));
                });
    }

    @Test
    void anyCatchAllSatisfiesExhaustivenessAndIsFlaggedForTheWarning() {
        ValidationEntry entry = entry("$.x", subCheck(Set.of(CheckKind.ANY), "true", "unconstrained"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.INT, PositionSignature.STRING, PositionSignature.NULL),
                PositionSignature.MAP);
        assertThat(compiled.usesAnyCatchAll()).isTrue();
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(1)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("x")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(CheckValue.Null.INSTANCE))).isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void specificSubCheckWinsOverTheCatchAll() {
        ValidationSubCheck stringSpecific = stringSubCheck("value == 'ok'");
        ValidationSubCheck catchAll = subCheck(Set.of(CheckKind.ANY), "false", "anything else");
        ValidationEntry entry = entry("$.x", stringSpecific, catchAll);
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.STRING, PositionSignature.INT),
                PositionSignature.MAP);
        // The string position routes to the specific sub-check (passes), not to the catch-all (always fails).
        assertThat(compiled.evaluate(ctx(new CheckValue.String("ok")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("no")))).isInstanceOf(CheckOutcome.Fail.class);
        // The int position routes to the catch-all (always fails).
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(1)))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(compiled.route(new CheckValue.String("ok"))).isSameAs(stringSpecific);
        assertThat(compiled.route(new CheckValue.Int(1))).isSameAs(catchAll);
    }

    @Test
    void catchAllUnreachableWhenSpecificsCoverEverythingIsAConfigurationFailure() {
        ValidationEntry entry = entry("$.x",
                stringSubCheck("value == 'x'"),
                subCheck(Set.of(CheckKind.ANY), "true", "unconstrained"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry, EnumSet.of(PositionSignature.STRING), PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .satisfies(e -> assertThat(((CheckCompileException) e).issues())
                        .anyMatch(i -> i.contains("index 1") && i.contains("any")));
    }

    @Test
    void decimalBindsAsDoubleForExhaustiveness() {
        // A schema admitting decimal enumerates the DECIMAL candidate; kind: double covers it.
        ValidationEntry entry = entry("$.x",
                subCheck(Set.of(CheckKind.DOUBLE), "value >= 0.0", "must be non-negative"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.DECIMAL),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Decimal(new BigDecimal("19.99"))))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Decimal(new BigDecimal("-1")))))
                .isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void dateBindsAsTimestampForExhaustiveness() {
        // A schema admitting date enumerates the DATE candidate; kind: timestamp covers it (midnight UTC).
        ValidationEntry entry = entry("$.x",
                subCheck(Set.of(CheckKind.TIMESTAMP), "value > timestamp('2020-01-01T00:00:00Z')", "after 2020"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.DATE),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Date(LocalDate.of(2024, 3, 1))))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Date(LocalDate.of(2010, 3, 1)))))
                .isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void presentButNullRoutesToTheNullSubCheck() {
        // Present-but-null vs absent: the explicit null sub-check admits the NULL candidate; an explicit null
        // on the wire is a match, and the string predicate never sees it.
        ValidationEntry entry = entry("$.x",
                stringSubCheck("value.matches('^[0-9]{3,4}$')"),
                subCheck(Set.of(CheckKind.NULL), "true", "may carry no cvv"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.STRING, PositionSignature.NULL),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(CheckValue.Null.INSTANCE))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("123")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.route(CheckValue.Null.INSTANCE).kinds()).containsExactly(CheckKind.NULL);
    }

    @Test
    void uint64DualMaterialisationWithIntIsCoveredByListValuedKind() {
        // Open-enum adjacent: a uint-typed position routes to the uint sub-check; kind list values admit
        // both the CEL int and uint signatures an open-enum schema can produce.
        ValidationEntry entry = entry("$.x",
                subCheck(Set.of(CheckKind.INT, CheckKind.UINT), "double(value) > 0.0", "positive"));
        CompiledValidation compiled = CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.INT, PositionSignature.UINT),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(3)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Uint(new BigInteger("18446744073709551615")))))
                .isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void admittedButNotTypeCheckingIsACompileFailureNotAnExhaustivenessFailure() {
        // INT routes to the sub-check (it is covered) but the predicate cannot type-check against INT —
        // a compile failure. Not a coverage failure: the candidate was admitted, it just failed to compile.
        ValidationEntry entry = entry("$.x", intSubCheck("value.matches('^x$')"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .satisfies(e -> {
                    List<String> issues = ((CheckCompileException) e).issues();
                    assertThat(issues).anyMatch(i -> i.contains("INT"));
                    assertThat(issues).noneMatch(i -> i.contains("admitted by no sub-check"));
                    assertThat(issues).noneMatch(i -> i.contains("no candidate"));
                });
    }

    @Test
    void issuesFromAllCandidatesAreReportedTogether() {
        // A sub-check whose predicate fails against every candidate kind it admits reports every failure —
        // one complete report, not one-failure-per-restart.
        ValidationEntry entry = entry("$.x",
                subCheck(Set.of(CheckKind.INT, CheckKind.BOOL), "value.matches('^x$')", "m"));
        assertThatThrownBy(() -> CompiledValidation.typed(entry,
                EnumSet.of(PositionSignature.INT, PositionSignature.BOOL),
                PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .satisfies(e -> {
                    List<String> issues = ((CheckCompileException) e).issues();
                    assertThat(issues).anyMatch(i -> i.contains("INT")).anyMatch(i -> i.contains("BOOL"));
                });
    }

    @Test
    void usesAnyCatchAllIsFalseForSpecifics() {
        ValidationEntry entry = entry("$.x", intSubCheck("value > 0"));
        CompiledValidation compiled = CompiledValidation.typed(entry, EnumSet.of(PositionSignature.INT), PositionSignature.MAP);
        assertThat(compiled.usesAnyCatchAll()).isFalse();
    }

    @Test
    void cardinalityRulesDelegateToTheEntry() {
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"),
                List.of(intSubCheck("value > 0")), "m", 1, 3L);
        CompiledValidation compiled = CompiledValidation.typed(e, EnumSet.of(PositionSignature.INT), PositionSignature.MAP);
        assertThat(compiled.cardinalityFailed(0)).isTrue();
        assertThat(compiled.cardinalityFailed(1)).isFalse();
        assertThat(compiled.cardinalityFailed(4)).isTrue();
        assertThat(compiled.checkDue(0)).isFalse();
        assertThat(compiled.checkDue(1)).isTrue();
    }

    @Test
    void entryIsExposedForTheProblemAssembly() {
        ValidationEntry e = entry("$.x", intSubCheck("value > 0"));
        CompiledValidation compiled = CompiledValidation.untyped(e);
        assertThat(compiled.entry()).isSameAs(e);
    }

    @Test
    void maxMatchesZeroAbsenceAssertion() {
        ValidationEntry forbid = new ValidationEntry(PathProgram.compile("$.fax"),
                List.of(subCheck(Set.of(CheckKind.ANY), "true", "no fax")), "no-fax", 0, 0L);
        assertThat(forbid.cardinalityFailed(0)).isFalse();
        assertThat(forbid.cardinalityFailed(1)).isTrue();
        assertThat(forbid.maxMatches()).isZero();
    }
}
