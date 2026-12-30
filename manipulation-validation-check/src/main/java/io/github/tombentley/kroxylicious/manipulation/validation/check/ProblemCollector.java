/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.ArrayList;
import java.util.List;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

/**
 * Assembles the problems for one member: one {@link ValidationProblem} per failing sub-check per position, plus
 * at most one cardinality problem per entry — {@code code} from the entry, {@code locator} from the position
 * (bounded 256, escaped, by the sink) for check failures, {@code ""} for cardinality failures (the document as
 * a whole — there is no position). The message is the failing sub-check's static message, verbatim; cardinality
 * failures carry the entry's first sub-check's static message (the entry-level message convention; an
 * entry-level cardinality message override is a deferred question, not this release).
 *
 * <p>Deterministic ordering: cardinality problems first, then check failures, each class in configuration
 * order (insertion order). The total is capped at {@value ParseOptions#MAX_PROBLEMS} problems, mirroring the
 * schema-conformance convention; once the cap is reached, later problems are dropped (the list is "the first
 * ten", never a silent reordering). {@link #isFull()} lets a caller stop converting and evaluating early;
 * counting matches in the walk is unaffected.</p>
 *
 * <p>At most one cardinality problem per entry is the caller's responsibility (one call per entry per member);
 * minimum and maximum cannot co-fire (the config binding rejects {@code minMatches > maxMatches}), so an
 * entry contributes at most one cardinality problem. When the minimum-cardinality rule fires, the caller
 * must not call {@link #addCheckFailure(ValidationEntry, ValidationSubCheck, String)} for that entry — there
 * is nothing to check, and no double report. When the maximum fails, each matched element is still checked.</p>
 *
 * <p>Not thread-safe; one collector per member.</p>
 */
public final class ProblemCollector {

    private final int maxProblems;
    private final List<ValidationProblem> cardinality = new ArrayList<>();
    private final List<ValidationProblem> check = new ArrayList<>();

    /**
     * Creates a collector with the schema-conformance cap ({@link ParseOptions#MAX_PROBLEMS}).
     */
    public ProblemCollector() {
        this(ParseOptions.MAX_PROBLEMS);
    }

    /**
     * Creates a collector with the given cap.
     * @param maxProblems the cap; {@code 0} becomes {@code 1}; values above {@link ParseOptions#MAX_PROBLEMS}
     *                    become {@link ParseOptions#MAX_PROBLEMS}
     * @throws IllegalArgumentException if {@code maxProblems} is negative
     */
    public ProblemCollector(int maxProblems) {
        if (maxProblems < 0) {
            throw new IllegalArgumentException("maxProblems must not be negative: " + maxProblems);
        }
        this.maxProblems = Math.max(1, Math.min(maxProblems, ParseOptions.MAX_PROBLEMS));
    }

    /**
     * Whether the cap has been reached; further additions are dropped.
     * @return true when no more problems will be retained
     */
    public boolean isFull() {
        return cardinality.size() + check.size() >= maxProblems;
    }

    /**
     * Records a cardinality violation for the entry. At most one such call per entry per member is valid.
     * @param entry the entry whose multiplicity was violated (never null)
     * @return false if the collector was already full and the problem was dropped
     */
    public boolean addCardinalityFailure(ValidationEntry entry) {
        return add(cardinality, entry, entry.checks().get(0).message(), "");
    }

    /**
     * Records a failing sub-check at a position.
     * @param entry the entry whose sub-check failed (never null)
     * @param subCheck the sub-check that failed (never null)
     * @param locator the RFC 6901 locator of the matched position (never null; {@code ""} names the root)
     * @return false if the collector was already full and the problem was dropped
     */
    public boolean addCheckFailure(ValidationEntry entry, ValidationSubCheck subCheck, String locator) {
        if (subCheck == null) {
            throw new NullPointerException("subCheck must not be null");
        }
        if (locator == null) {
            throw new NullPointerException("locator must not be null");
        }
        return add(check, entry, subCheck.message(), locator);
    }

    private boolean add(List<ValidationProblem> target, ValidationEntry entry, String message, String locator) {
        if (entry == null) {
            throw new NullPointerException("entry must not be null");
        }
        if (isFull()) {
            return false;
        }
        target.add(new ValidationProblem(entry.code(), locator, message));
        return true;
    }

    /**
     * The retained problems: cardinality failures first (configuration order), then check failures (encounter
     * order), capped at the collector's maximum.
     * @return unmodifiable list; may be empty (never more than the cap)
     */
    public List<ValidationProblem> problems() {
        List<ValidationProblem> all = new ArrayList<>(cardinality.size() + check.size());
        all.addAll(cardinality);
        all.addAll(check);
        return List.copyOf(all);
    }
}
