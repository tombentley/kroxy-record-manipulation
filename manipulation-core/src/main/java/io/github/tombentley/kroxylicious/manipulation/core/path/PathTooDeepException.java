/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

/**
 * A walk over a payload tree descended past
 * {@link DepthGuard#MAX_DEPTH} nested containers. Unchecked: a tree deeper than the cap is effectively
 * hostile-shaped input, and the binding's walk has no other recovery.
 */
public class PathTooDeepException extends PathSelectionException {

    private final int depth;

    /**
     * Creates the exception.
     *
     * @param depth the depth that exceeded the cap
     */
    public PathTooDeepException(int depth) {
        super("path depth " + depth + " exceeds the " + DepthGuard.MAX_DEPTH + " container depth cap");
        this.depth = depth;
    }

    /**
     * The depth that was rejected.
     *
     * @return the offending depth
     */
    public int depth() {
        return depth;
    }
}
