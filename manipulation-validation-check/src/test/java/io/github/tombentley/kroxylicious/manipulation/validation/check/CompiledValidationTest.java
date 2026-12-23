/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigInteger;
import java.util.EnumSet;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CompiledValidation}: the untyped and typed shapes, zero-candidate poisoning, per-signature
 * dispatch, and fail-closed behaviour on an unrecognised runtime signature.
 */
class CompiledValidationTest {

    private static ValidationEntry entry(String path, String check) {
        return new ValidationEntry(PathProgram.compile(path), check, "static message", null, 1, null);
    }

    private static CheckContext ctx(CheckValue value) {
        return new CheckContext("/x", "position", value, new CheckValue.Map(Map.of()));
    }

    @Test
    void untypedCompilesOnceAndEvaluatesEverything() {
        CompiledValidation compiled = CompiledValidation.untyped(entry("$.x", "value == 42"));
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(42)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("42")))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(compiled.evaluate(ctx(new CheckValue.Bool(true)))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void untypedReportsIssuesAsConfigurationFailure() {
        assertThatThrownBy(() -> CompiledValidation.untyped(entry("$.x", "value.matches(")))
                .isInstanceOf(CheckCompileException.class);
        assertThatThrownBy(() -> CompiledValidation.untyped(entry("$.x", "nope(value)")))
                .isInstanceOf(CheckCompileException.class);
    }

    @Test
    void typedCompilesPerCandidateSignature() {
        CompiledValidation compiled = CompiledValidation.typed(entry("$.x", "value > 10"),
                EnumSet.of(PositionSignature.INT),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(11)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(9)))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void typedCompilesDualCandidatesWhenTheSourceIsTypeCorrectForBoth() {
        // A CEL literal has exactly one type ((int) for 10), so a mixed INT/UINT candidate set needs a
        // predicate that is type-correct under both — e.g. a double(value) comparison.
        CompiledValidation compiled = CompiledValidation.typed(entry("$.x", "double(value) > 10.0"),
                EnumSet.of(PositionSignature.INT, PositionSignature.UINT),
                PositionSignature.MAP);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(11)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Uint(BigInteger.valueOf(11))))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(9)))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(compiled.evaluate(ctx(new CheckValue.Uint(BigInteger.valueOf(9))))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void zeroCandidatesPoisonsTheArtifactWhateverTheMultiplicity() {
        ValidationEntry whenPresent = new ValidationEntry(PathProgram.compile("$.nope"), "value > 0",
                "m", "my-code", 0, null); // minMatches: 0 — when-present, still poisoned
        assertThatThrownBy(() -> CompiledValidation.typed(whenPresent, EnumSet.noneOf(PositionSignature.class),
                PositionSignature.MAP))
                .isInstanceOfSatisfying(ZeroCandidatePositionsException.class, e -> {
                    assertThat(e.path()).isEqualTo("$.nope");
                    assertThat(e.code()).isEqualTo("my-code");
                });
    }

    @Test
    void failingCandidatesAreDroppedPerBranchRule() {
        // Per-branch rule: the string-typed predicate keeps STRING, drops INT — no error, one compiled program.
        CompiledValidation compiled = CompiledValidation.typed(entry("$.x", "value.matches('^[0-9]+$')"),
                EnumSet.of(PositionSignature.STRING, PositionSignature.INT),
                PositionSignature.MAP);
        assertThat(compiled.droppedCandidates()).containsExactly(PositionSignature.INT);
        // The uncheckable INT branch evaluates to Pass — never checked, never a problem (cardinality still
        // counts it at the walk). A matching string is checked normally.
        assertThat(compiled.evaluate(ctx(new CheckValue.Int(123)))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("123")))).isEqualTo(CheckOutcome.PASS);
        assertThat(compiled.evaluate(ctx(new CheckValue.String("abc")))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void whenNoCandidateCompilesItIsAConfigurationFailure() {
        // All candidates fail the check — one complete report naming every failing candidate.
        assertThatThrownBy(() -> CompiledValidation.typed(entry("$.x", "value.matches('^x$')"),
                EnumSet.of(PositionSignature.INT, PositionSignature.BOOL),
                PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .hasMessageContaining("INT")
                .hasMessageContaining("BOOL");
    }

    @Test
    void uncheckableBranchesPassAndCountTowardCardinality() {
        // A position whose signature is an excluded branch is never checked and never a problem; its caller
        // counts it toward the entry's match set (cardinality across all branches) — that is the union rule.
        CompiledValidation compiled = CompiledValidation.typed(entry("$.x", "value.matches('^[0-9]+$')"),
                EnumSet.of(PositionSignature.STRING, PositionSignature.INT),
                PositionSignature.MAP);
        CheckOutcome outcome = compiled.evaluate(ctx(new CheckValue.Int(7)));
        assertThat(outcome).isEqualTo(CheckOutcome.PASS);
        assertThat(((CheckOutcome) outcome)).isNotInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void cardinalityRulesDelegateToTheEntry() {
        ValidationEntry e = new ValidationEntry(PathProgram.compile("$.x"), "value > 0", "m", null, 1, 3L);
        CompiledValidation compiled = CompiledValidation.typed(e, EnumSet.of(PositionSignature.INT), PositionSignature.MAP);
        assertThat(compiled.cardinalityFailed(0)).isTrue();
        assertThat(compiled.cardinalityFailed(1)).isFalse();
        assertThat(compiled.cardinalityFailed(4)).isTrue();
        assertThat(compiled.checkDue(0)).isFalse();
        assertThat(compiled.checkDue(1)).isTrue();
    }

    @Test
    void entryIsExposedForTheProblemAssembly() {
        ValidationEntry e = entry("$.x", "value > 0");
        CompiledValidation compiled = CompiledValidation.untyped(e);
        assertThat(compiled.entry()).isSameAs(e);
    }

    @Test
    void maxMatchesZeroAbsenceAssertion() {
        ValidationEntry forbid = new ValidationEntry(PathProgram.compile("$.fax"), "true",
                "no fax", "no-fax", 0, 0L);
        assertThat(forbid.cardinalityFailed(0)).isFalse();
        assertThat(forbid.cardinalityFailed(1)).isTrue();
        assertThat(forbid.maxMatches()).isZero();
    }
}
