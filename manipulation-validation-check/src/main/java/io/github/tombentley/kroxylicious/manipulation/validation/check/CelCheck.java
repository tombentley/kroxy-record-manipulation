/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import dev.cel.bundle.Cel;
import dev.cel.bundle.CelFactory;
import dev.cel.common.CelValidationResult;
import dev.cel.common.types.SimpleType;
import dev.cel.runtime.CelEvaluationException;
import dev.cel.runtime.CelRuntime;

/**
 * The CEL backend: a compiled, per position-type-signature predicate over the {@code value} and {@code this}
 * environment.
 *
 * <p>Compilation happens at artifact-build time only — {@link #compile(String, PositionSignature,
 * PositionSignature)} is never called on the per-record path. The checker is the cel-java type checker: a
 * predicate that does not type-check (or parse, or resolve overloads) is a configuration failure reported as
 * {@link CheckCompileException} naming the offending construct. Per position-type-signature compilation
 * happens once per candidate signature; see {@code CompiledValidation} for the fan-out.</p>
 *
 * <p>Evaluation never throws. An engine exception — a runtime type mismatch slip, an invalid RE2 pattern in
 * a {@code matches(...)} literal, anything — is a {@link CheckOutcome.Fail} with a static detail. The reason:
 * CEL error messages can embed operands (map keys are payload content), so the exception message is never
 * propagated into a problem or a failure message.</p>
 *
 * <p>Safety properties inherited from cel-java and pinned here: RE2-backed regex in {@code matches(...)}
 * (no ReDoS), no recursion, structurally terminating comprehensions bounded by the real collection sizes, and
 * the 4 KiB source cap enforced at {@link ValidationSubCheck} construction. cel-java has no evaluation cost
 * budget; termination rests on those properties.</p>
 *
 * <p>Instances are immutable and thread-safe; the compiled program is shared across records.</p>
 */
public final class CelCheck implements Check {

    private static final String FAIL_DETAIL = "check did not hold";

    private final CelRuntime.Program program;

    private CelCheck(CelRuntime.Program program) {
        this.program = program;
    }

    /**
     * Compiles {@code source} against the given value and root-document signatures.
     *
     * @param source the check source (never null; the entry cap applies when the caller goes through
     *               {@link ValidationEntry})
     * @param value the signature of the position the predicate's {@code value} binds to (never null)
     * @param root the signature of the root document the predicate's {@code this} binds to (never null)
     * @return the compiled check (never null)
     * @throws CheckCompileException if the source does not parse, does not type-check, or does not return
     *         a boolean — the message carries every issue found
     */
    public static CelCheck compile(String source, PositionSignature value, PositionSignature root) {
        Cel cel = CelFactory.standardCelBuilder()
                .addVar("value", CelSignature.valueType(value))
                .addVar("this", CelSignature.documentType(root))
                .setResultType(SimpleType.BOOL)
                .build();
        CelValidationResult result = cel.compile(source);
        if (result.hasError()) {
            throw new CheckCompileException(issuesFor(source, value, result));
        }
        try {
            return new CelCheck(cel.createProgram(result.getAst()));
        }
        catch (CelEvaluationException | dev.cel.common.CelValidationException e) {
            // The AST came from the checker; a program-construction failure here is an engine invariant break,
            // not an operator error. Surface it as a compile failure rather than an unchecked throw.
            throw new CheckCompileException(List.of("value " + value + ": failed to build the evaluation program"));
        }
    }

    @Override
    public CheckOutcome check(CheckContext context) {
        Map<String, Object> activation;
        try {
            activation = Map.of(
                    "value", CelValues.toActivation(context.value()),
                    "this", CelValues.toActivation(context.document()));
        }
        catch (RuntimeException e) {
            // Conversion broke an engine invariant (e.g. an unrepresentable value). Fail closed, static detail.
            return CheckOutcome.fail(FAIL_DETAIL);
        }
        try {
            Object result = program.eval(activation);
            if (result instanceof Boolean bool) {
                return bool ? CheckOutcome.PASS : CheckOutcome.fail(FAIL_DETAIL);
            }
            // setResultType(BOOL) makes a non-boolean result unrepresentable post-check; unreachable.
            return CheckOutcome.fail(FAIL_DETAIL);
        }
        catch (CelEvaluationException e) {
            // Never propagate the engine's message: it can embed operands (map keys are payload content).
            return CheckOutcome.fail(FAIL_DETAIL);
        }
    }

    private static List<String> issuesFor(String source, PositionSignature value, CelValidationResult result) {
        List<String> issues = new ArrayList<>();
        for (dev.cel.common.CelIssue issue : result.getAllIssues()) {
            issues.add("value " + value + ": " + issue);
        }
        // Defensive: a result with hasError() set but no issues must still name the entry's problem.
        if (issues.isEmpty()) {
            issues.add("value " + value + ": " + Optional.ofNullable(result.getErrorString())
                    .map(s -> s.isEmpty() ? "unknown compile error" : s)
                    .orElse("unknown compile error"));
        }
        return issues;
    }
}
