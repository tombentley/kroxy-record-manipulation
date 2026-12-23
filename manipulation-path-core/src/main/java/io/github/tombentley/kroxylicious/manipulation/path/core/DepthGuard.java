/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

/**
 * The depth cap every binding enforces while descending a payload tree.
 *
 * <p>Selection terminates structurally — the grammar has no expression language — but a tree can still nest
 * deeper than any stack budget. Every binding's walk checks {@link #check(int)} at each container descent, so
 * no format can descend past {@link #MAX_DEPTH} levels. Protobuf additionally relies on the wire parser's own
 * nesting cap before the walk ever runs.</p>
 */
public final class DepthGuard {

    /**
     * The maximum container descent, in levels, a walk may make. Fixed at 1024; changing it is a deliberate,
     * family-wide decision, not a tuning knob.
     */
    public static final int MAX_DEPTH = 1024;

    private DepthGuard() {
    }

    /**
     * Throws {@link PathTooDeepException} when {@code depth} exceeds {@link #MAX_DEPTH}.
     *
     * @param depth the current container descent depth, with the root's children at depth 1
     * @throws PathTooDeepException when {@code depth} exceeds {@link #MAX_DEPTH}
     */
    public static void check(int depth) {
        if (depth > MAX_DEPTH) {
            throw new PathTooDeepException(depth);
        }
    }
}
