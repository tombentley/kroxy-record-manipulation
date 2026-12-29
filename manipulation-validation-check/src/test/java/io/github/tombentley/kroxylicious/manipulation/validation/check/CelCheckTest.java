/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.google.protobuf.ByteString;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The compile matrix and the evaluation semantics of {@link CelCheck}: per position-type-signature
 * compilation, engine errors as configuration failures, RE2-backed regex, the {@code value}/{@code this}
 * environment, and the rule that evaluation never throws.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CelCheckTest {

    private static CheckContext ctx(CheckValue value, CheckValue document) {
        return new CheckContext("/x", "position-token", value, document);
    }

    private static CheckValue doc(Map<String, CheckValue> fields) {
        return new CheckValue.Map(fields);
    }

    // ---------- compile matrix: typed positions ----------

    @Test
    void compilesAgainstEverySignature() {
        assertThat(CelCheck.compile("value == true", PositionSignature.BOOL, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value > 10", PositionSignature.INT, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value > 10u", PositionSignature.UINT, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value >= 1.5", PositionSignature.DOUBLE, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value >= 0.0", PositionSignature.DECIMAL, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value.matches('^[0-9]+$')", PositionSignature.STRING, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value.size() > 0", PositionSignature.BYTES, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value > timestamp('2020-01-01T00:00:00Z')", PositionSignature.TIMESTAMP,
                PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value == timestamp('2024-03-01T00:00:00Z')", PositionSignature.DATE,
                PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value['k'] == 'v'", PositionSignature.MAP, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value.size() == 2", PositionSignature.LIST, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value == null", PositionSignature.NULL, PositionSignature.MAP)).isNotNull();
        assertThat(CelCheck.compile("value == 42", PositionSignature.UNTYPED, PositionSignature.UNTYPED)).isNotNull();
    }

    @Test
    void typeErrorIsAConfigurationFailureNamingTheSignature() {
        try {
            CelCheck.compile("value > 'abc'", PositionSignature.INT, PositionSignature.MAP);
            throw new AssertionError("expected CheckCompileException");
        }
        catch (CheckCompileException e) {
            assertThat(e.issues()).isNotEmpty();
            assertThat(e.getMessage()).contains("INT");
        }
    }

    @Test
    void stringOnlyCheckFailsToCompileAgainstInt() {
        assertThatThrownBy(() -> CelCheck.compile("value.matches('^x$')", PositionSignature.INT, PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .hasMessageContaining("INT");
    }

    @Test
    void unknownFunctionIsAConfigurationFailure() {
        assertThatThrownBy(() -> CelCheck.compile("frob(value)", PositionSignature.INT, PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class);
    }

    @Test
    void syntaxErrorIsAConfigurationFailure() {
        assertThatThrownBy(() -> CelCheck.compile("value +", PositionSignature.INT, PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class);
    }

    @Test
    void nonBooleanResultIsRejectedAtCompileTime() {
        // setResultType(BOOL) pins the result; a predicate over ints is a startup failure, never a record outcome
        assertThatThrownBy(() -> CelCheck.compile("value + 1", PositionSignature.INT, PositionSignature.MAP))
                .isInstanceOf(CheckCompileException.class)
                .hasMessageContaining("bool");
    }

    @Test
    void issuesFromAllSignaturesAreReportedTogether() {
        // A check that fails against both candidate signatures reports both — one complete report,
        // not one-failure-per-restart.
        try {
            CompiledValidation.typed(
                    new ValidationEntry(io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram.compile("$.x"),
                            List.of(new ValidationSubCheck(java.util.Set.of(CheckKind.INT, CheckKind.BOOL),
                                    "value.matches('^x$')", "m")),
                            null, 1, null),
                    java.util.EnumSet.of(PositionSignature.INT, PositionSignature.BOOL),
                    PositionSignature.MAP);
        }
        catch (CheckCompileException e) {
            assertThat(e.issues()).anyMatch(i -> i.contains("INT"))
                    .anyMatch(i -> i.contains("BOOL"));
            return;
        }
        throw new AssertionError("expected CheckCompileException");
    }

    @Test
    void zeroCandidatesPoisonsTheArtifact() {
        ValidationEntry entry = new ValidationEntry(
                io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram.compile("$.nope"),
                List.of(new ValidationSubCheck(java.util.Set.of(CheckKind.INT), "value > 0", "m")),
                "my-code", 1, null);
        assertThatThrownBy(() -> CompiledValidation.typed(entry, java.util.EnumSet.noneOf(PositionSignature.class),
                PositionSignature.MAP))
                .isInstanceOf(ZeroCandidatePositionsException.class)
                .hasMessageContaining("$.nope")
                .hasMessageContaining("my-code");
    }

    // ---------- evaluation semantics ----------

    @Test
    void intPositionCheckEvaluatesExactly() {
        CelCheck check = CelCheck.compile("value > 10", PositionSignature.INT, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Int(11), doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.Int(10), doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(check.check(ctx(new CheckValue.Int(-5), doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void uint64BeyondInt64MaxIsExact() {
        CelCheck gt = CelCheck.compile("value > 18446744073709551610u", PositionSignature.UINT, PositionSignature.MAP);
        CheckValue max = new CheckValue.Uint(new BigInteger("18446744073709551615"));
        CheckValue almost = new CheckValue.Uint(new BigInteger("18446744073709551610"));
        assertThat(gt.check(ctx(max, doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
        assertThat(gt.check(ctx(almost, doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);

        CelCheck eq = CelCheck.compile("value == 18446744073709551615u", PositionSignature.UINT, PositionSignature.MAP);
        assertThat(eq.check(ctx(max, doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void uint64AboveLongMaxValueComparesCorrectlyInCel() {
        CelCheck check = CelCheck.compile("value > 9223372036854775807u", PositionSignature.UINT, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Uint(BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE)), doc(Map.of()))))
                .isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.Uint(BigInteger.valueOf(Long.MAX_VALUE)), doc(Map.of()))))
                .isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void stringPositionMatchesRe2() {
        CelCheck check = CelCheck.compile("value.matches('^[0-9]{12,19}$')", PositionSignature.STRING, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.String("123456789012"), doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.String("1234"), doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void re2RejectsBackReferencesAtEvaluationTime() {
        // RE2 has no backreferences; a JDK-regex engine would accept this program at runtime.
        // The engine reports the failure; we fail closed with a static detail, never an exception.
        CelCheck check = CelCheck.compile("value.matches('(a)\\\\1')", PositionSignature.STRING, PositionSignature.MAP);
        CheckOutcome outcome = check.check(ctx(new CheckValue.String("aa"), doc(Map.of())));
        assertThat(outcome).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(((CheckOutcome.Fail) outcome).staticDetail()).doesNotContain("aa").doesNotContain("(a)");
    }

    @Test
    void re2RejectsMalformedClassesWithoutThrowing() {
        CelCheck check = CelCheck.compile("value.matches('[a-z')", PositionSignature.STRING, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.String("a"), doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void thisBindingBindsTheWholeDocument() {
        CheckValue document = doc(Map.of(
                "start", new CheckValue.Int(10),
                "end", new CheckValue.Int(20)));
        CelCheck ok = CelCheck.compile("this['end'] >= this['start']", PositionSignature.INT, PositionSignature.MAP);
        assertThat(ok.check(ctx(new CheckValue.Int(1), document))).isEqualTo(CheckOutcome.PASS);

        CheckValue violating = doc(Map.of(
                "start", new CheckValue.Int(20),
                "end", new CheckValue.Int(10)));
        assertThat(ok.check(ctx(new CheckValue.Int(1), violating))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void thisBindingComputesCrossFieldSums() {
        CheckValue document = doc(Map.of(
                "a", new CheckValue.Int(2),
                "b", new CheckValue.Int(3),
                "total", new CheckValue.Int(5)));
        CelCheck check = CelCheck.compile("this['a'] + this['b'] == this['total']", PositionSignature.INT, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Int(0), document))).isEqualTo(CheckOutcome.PASS);

        CheckValue violating = doc(Map.of(
                "a", new CheckValue.Int(2),
                "b", new CheckValue.Int(3),
                "total", new CheckValue.Int(6)));
        assertThat(check.check(ctx(new CheckValue.Int(0), violating))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void dateBindsAsTimestampAtMidnightUtc() {
        // CEL has no date type; the model's Date binds as timestamp('YYYY-MM-01T00:00:00Z') at midnight UTC.
        CelCheck check = CelCheck.compile("value == timestamp('2024-03-01T00:00:00Z')", PositionSignature.DATE, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Date(LocalDate.of(2024, 3, 1)), doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.Date(LocalDate.of(2024, 3, 2)), doc(Map.of())))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void timestampPositionEvaluatesAgainstLiterals() {
        CelCheck check = CelCheck.compile("value > timestamp('2020-01-01T00:00:00Z')", PositionSignature.TIMESTAMP,
                PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Timestamp(Instant.ofEpochSecond(1700000000L)), doc(Map.of()))))
                .isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.Timestamp(Instant.ofEpochSecond(1000000000L)), doc(Map.of()))))
                .isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void decimalBindsAsDoubleAndCompares() {
        CelCheck bounds = CelCheck.compile("value >= 0.0", PositionSignature.DECIMAL, PositionSignature.MAP);
        assertThat(bounds.check(ctx(new CheckValue.Decimal(new BigDecimal("19.99")), doc(Map.of())))).isEqualTo(CheckOutcome.PASS);

        CelCheck equality = CelCheck.compile("value == 19.99", PositionSignature.DECIMAL, PositionSignature.MAP);
        assertThat(equality.check(ctx(new CheckValue.Decimal(new BigDecimal("19.99")), doc(Map.of())))).isEqualTo(CheckOutcome.PASS);

        // Documented approximation: exact-equality on large magnitudes is a meaningless predicate in CEL.
        CelCheck huge = CelCheck.compile("value == 123456789012345678.90", PositionSignature.DECIMAL, PositionSignature.MAP);
        // (double) 123456789012345678.90 == (double) 123456789012345678.90 regardless of exactness — the
        // check answers as a double comparison. This test pins the binding, not CEL's precision.
        assertThat(huge.check(ctx(new CheckValue.Decimal(new BigDecimal("123456789012345678.90")), doc(Map.of()))))
                .isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void nullPositionBindsAndComparesToNull() {
        CelCheck check = CelCheck.compile("value == null", PositionSignature.NULL, PositionSignature.MAP);
        assertThat(check.check(ctx(CheckValue.Null.INSTANCE, doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void bytesPositionCarriesASize() {
        CelCheck check = CelCheck.compile("value.size() == 3", PositionSignature.BYTES, PositionSignature.MAP);
        assertThat(check.check(ctx(new CheckValue.Bytes(ByteString.copyFrom(new byte[]{ 1, 2, 3 })), doc(Map.of()))))
                .isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.Bytes(ByteString.copyFrom(new byte[]{ 1, 2 })), doc(Map.of()))))
                .isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void listAndMapPositionsBindTheirShapes() {
        CelCheck listCheck = CelCheck.compile("value.size() == 2", PositionSignature.LIST, PositionSignature.MAP);
        CheckValue list = new CheckValue.List(List.of(new CheckValue.Int(1), new CheckValue.Int(2)));
        assertThat(listCheck.check(ctx(list, doc(Map.of())))).isEqualTo(CheckOutcome.PASS);

        CelCheck mapCheck = CelCheck.compile("value['k'] == 'v'", PositionSignature.MAP, PositionSignature.MAP);
        CheckValue map = new CheckValue.Map(Map.of("k", new CheckValue.String("v")));
        assertThat(mapCheck.check(ctx(map, doc(Map.of())))).isEqualTo(CheckOutcome.PASS);
    }

    @Test
    void untypedEnvironmentEvalutesDynamicValues() {
        CelCheck check = CelCheck.compile("value == 42", PositionSignature.UNTYPED, PositionSignature.UNTYPED);
        assertThat(check.check(ctx(new CheckValue.Int(42), new CheckValue.Int(42)))).isEqualTo(CheckOutcome.PASS);
        assertThat(check.check(ctx(new CheckValue.String("42"), new CheckValue.String("42")))).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void evaluationNeverThrowsEvenWhenTheEngineTrips() {
        // An expression that cannot fault at compile time but trips at evaluation time must still be a Fail,
        // never an exception on the record path.
        CelCheck check = CelCheck.compile("value.matches('[a-z')", PositionSignature.STRING, PositionSignature.MAP);
        CheckOutcome outcome = check.check(ctx(new CheckValue.String("x"), doc(Map.of())));
        assertThat(outcome).isInstanceOf(CheckOutcome.Fail.class);
    }

    @Test
    void staticDetailNeverCarriesPayloadContent() {
        CelCheck check = CelCheck.compile("value.matches('^SECRET-[0-9]+$')", PositionSignature.STRING, PositionSignature.MAP);
        CheckOutcome outcome = check.check(ctx(new CheckValue.String("hunter2-SECRET-123"), doc(Map.of())));
        assertThat(outcome).isInstanceOf(CheckOutcome.Fail.class);
        assertThat(((CheckOutcome.Fail) outcome).staticDetail())
                .doesNotContain("hunter2")
                .doesNotContain("SECRET-123");
    }

    @Test
    void expressionCannotInfluenceTheFailureMessage() {
        // Policy A: the problem's message is the entry's static configured message, verbatim; the expression
        // is a boolean predicate and contributes nothing. Assemble a failing entry and assert byte-equality.
        String configured = "card number must be 12-19 digits";
        ValidationEntry entry = new ValidationEntry(
                io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram.compile("$.card.number"),
                List.of(new ValidationSubCheck(java.util.Set.of(CheckKind.STRING),
                        "value.matches('^[0-9]{12,19}$')", configured)),
                "card-number-format", 1, null);
        ProblemCollector collector = new ProblemCollector();
        CelCheck check = CelCheck.compile(entry.checks().get(0).check(), PositionSignature.STRING, PositionSignature.MAP);
        CheckOutcome outcome = check.check(ctx(new CheckValue.String("not-a-number"), doc(Map.of())));
        assertThat(outcome).isInstanceOf(CheckOutcome.Fail.class);
        collector.addCheckFailure(entry, entry.checks().get(0), "/card/number");
        assertThat(collector.problems()).singleElement().satisfies(problem -> {
            assertThat(problem.message()).isEqualTo(configured);
            assertThat(problem.code()).isEqualTo("card-number-format");
            assertThat(problem.locator()).isEqualTo("/card/number");
        });
    }
}
