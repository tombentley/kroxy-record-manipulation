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
 * A permanent failure: the member's payload conformed to its schema, and violated a configured
 * business-domain rule — a postcode that is not well-formed for GB, a numeric bound, a cross-field
 * invariant. Carries the bounded, capped, defensive-copied list of {@link ValidationProblem}s found, and
 * nothing else.
 *
 * <p>This is deliberately the sibling of {@link SchemaConformanceException}, never a kind of it. The two
 * name different causes with different attribution: a payload that does not deserialize or does not match its
 * schema is a producer fault (and {@code SchemaConformanceException} says so); a member that breaks an
 * operator-authored business constraint violates a rule the deployer chose. A consumer of logs or
 * {@code recordErrors} that sees one must be able to tell which it saw — they are distinguished by type,
 * never by message text or by the problems' codes.</p>
 *
 * <p>Like its sibling, it extends {@link PermanentTransformException}, never a registry exception: a business
 * rule fault is attributable to the record the member came from, never to the schema id, and must not poison
 * a registry cache. Step attribution comes from the pipeline that raised it; this type carries no stage
 * identity of its own.</p>
 *
 * <p>The problems list is capped at {@link ParseOptions#MAX_PROBLEMS} — the first in encounter order —
 * and defensive-copied into an unmodifiable list. The message is the problems joined by {@code "; "}, each
 * rendered as {@code code + " at " + locator + ": " + message}; every component is already bounded and
 * control-character-escaped by {@link ValidationProblem}, so the joined message is bounded and log-safe
 * (not redacted — payload-derived content reaches logs as it was escaped).</p>
 *
 * <p>Emit it only from a step that maps a domain-validation outcome to a failure the way the pipeline
 * expects; do not throw it for anything but a business-rule violation. A payload that fails its schema is
 * {@link SchemaConformanceException}'s failure, not this one's.</p>
 */
public final class ValidationException extends PermanentTransformException {

    private final List<ValidationProblem> problems;

    /**
     * Creates a domain-validation failure carrying the given problems.
     * @param problems the problems found (never null, never empty; capped at {@link ParseOptions#MAX_PROBLEMS};
     *                 defensively copied)
     * @throws IllegalArgumentException if {@code problems} is empty
     * @throws NullPointerException if {@code problems} is null or contains a null element
     */
    public ValidationException(List<ValidationProblem> problems) {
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
                    "problems must not be empty; a failure with no problems is not a ValidationException");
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
