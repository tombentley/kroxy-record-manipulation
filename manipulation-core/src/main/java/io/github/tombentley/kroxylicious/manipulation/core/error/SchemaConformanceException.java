/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

/**
 * A permanent failure: the member's payload parsed — or failed to parse — and did not conform. Carries the
 * bounded, capped, defensive-copied list of {@link ValidationProblem}s found, and nothing else.
 *
 * <p>This is deliberately a sibling of the registry-content failures rather than a kind of them (it extends
 * {@link PermanentTransformException}, never a registry exception): a payload fault is attributable to the
 * record the member came from, never to the schema id, and must not poison a registry cache. Step attribution
 * comes from the pipeline that raised it; this type carries no stage identity of its own.</p>
 *
 * <p>The problems list is capped at {@link ParseOptions#MAX_PROBLEMS} — the first in encounter order
 * (parse artifacts sort by (locator, code)) — and defensive-copied into an unmodifiable list. The message is
 * the problems joined by {@code "; "}, each rendered as {@code code + " at " + locator + ": " + message};
 * every component is already bounded and control-character-escaped by {@link ValidationProblem}, so the joined
 * message is bounded and log-safe (not redacted — payload-derived content reaches logs as it was escaped).</p>
 *
 * <p>Completing a parse with problems is the artifact's channel; this exception is how the bridging machinery
 * turns that data into a failure the filter can attribute and report. Emit it only from a step that maps a
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Result.Problems} outcome to a failure the
 * way the pipeline expects; do not throw it for anything but non-conformance.</p>
 *
 * <p>Its sibling is {@link ValidationException}: a payload that conforms to its schema but violates a
 * configured business-domain rule fails there instead. Deserialization inability and schema mismatch are this
 * type's causes; a business-rule violation is that type's cause — the two are distinct on purpose, so a
 * consumer of logs and {@code recordErrors} can tell a producer fault from a deployer-authored constraint.
 * Never reuse this type for domain-validation failures.</p>
 */
public final class SchemaConformanceException extends PermanentTransformException {

    private final List<ValidationProblem> problems;

    /**
     * Creates a conformance failure carrying the given problems.
     * @param problems the problems found (never null, never empty; capped at {@link ParseOptions#MAX_PROBLEMS};
     *                 defensively copied)
     * @throws IllegalArgumentException if {@code problems} is empty
     * @throws NullPointerException if {@code problems} is null or contains a null element
     */
    public SchemaConformanceException(List<ValidationProblem> problems) {
        super(describe(validate(problems)));
        this.problems = validate(problems);
    }

    /**
     * The capped, unmodifiable list of problems — a copy (at most {@link ParseOptions#MAX_PROBLEMS},
     * first in encounter order).
     * @return the problems (never null, never empty)
     */
    public List<ValidationProblem> problems() {
        return List.copyOf(problems);
    }

    private static List<ValidationProblem> validate(List<ValidationProblem> problems) {
        Objects.requireNonNull(problems, "problems must not be null");
        List<ValidationProblem> copy = List.copyOf(problems);
        if (copy.isEmpty()) {
            throw new IllegalArgumentException(
                    "problems must not be empty; a failure with no problems is not a SchemaConformanceException");
        }
        if (copy.size() > ParseOptions.MAX_PROBLEMS) {
            return List.copyOf(copy.subList(0, ParseOptions.MAX_PROBLEMS));
        }
        return copy;
    }

    private static String describe(List<ValidationProblem> problems) {
        return problems.stream()
                .map(p -> p.code() + " at " + p.locator() + ": " + p.message())
                .collect(Collectors.joining("; "));
    }
}
