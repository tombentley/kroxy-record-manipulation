/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import java.util.Objects;

/**
 * One compiled step of a selector: an axis (how deep from the current position to look) and a
 * {@link Selector} (what to look for).
 *
 * <p>The grammar has no descendant index ({@code ..[0]} is rejected at compile time), and this constructor
 * enforces the same rule — an axis/selector combination the grammar cannot produce must not be assembled by
 * hand either.</p>
 *
 * @param axis whether the segment applies at the current level ({@link Axis#CHILD}) or at every level down to
 *        and including the current node's descendants ({@link Axis#DESCENDANT}, written {@code ..} in a selector)
 * @param selector what positions the segment selects
 */
public record Segment(Axis axis, Selector selector) {

    public Segment {
        Objects.requireNonNull(axis, "axis");
        Objects.requireNonNull(selector, "selector");
        if (axis == Axis.DESCENDANT && selector instanceof Selector.Index) {
            throw new IllegalArgumentException("the grammar has no descendant index selector");
        }
    }

    /**
     * The axis of a {@link Segment}.
     */
    public enum Axis {
        /** Apply the selector at the current level only. */
        CHILD,
        /** Apply the selector at every level, from the current node downwards. */
        DESCENDANT,
    }
}
