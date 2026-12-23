/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.List;
import java.util.Objects;

/**
 * One or more configuration failures at artifact-build time (and, with a pinned schema, at startup) — never on
 * the per-record path. Carries a check that does not type-check against the position signature it routed to, an
 * uncovered candidate position signature (the schema can produce a position no sub-check admits), or an
 * unreachable sub-check (a sub-check no candidate routes to). The failure classes are reported together in one
 * complete pass, not one-failure-per-restart.
 *
 * <p>Carries every issue found across the candidate signatures, not just the first. Each issue is bounded and
 * control-character-escaped. The issues never carry record content; they carry the check source (the Proxy
 * User's own configuration), the offending CEL construct's source location, the type mismatch, and the candidate
 * signature or sub-check index.</p>
 */
public final class CheckCompileException extends IllegalArgumentException {

    private static final int ISSUE_LIMIT = 512;

    private final List<String> issues;

    /**
     * Creates the exception from issue strings; each is bounded to {@value #ISSUE_LIMIT} units and escaped.
     * @param issues the issues found (never null; may be empty — the message says so)
     */
    public CheckCompileException(List<String> issues) {
        super(message(issues));
        this.issues = issues.stream()
                .map(issue -> Bounds.bounded(Objects.requireNonNull(issue, "issue must not be null"), ISSUE_LIMIT))
                .toList();
    }

    /**
     * The issues found, in the order they were collected.
     * @return a fresh copy of the issues; unmodifiable (never null; may be empty)
     */
    public List<String> issues() {
        return List.copyOf(issues);
    }

    private static String message(List<String> issues) {
        if (issues.isEmpty()) {
            return "check failed to compile";
        }
        return String.join("; ", issues);
    }
}
