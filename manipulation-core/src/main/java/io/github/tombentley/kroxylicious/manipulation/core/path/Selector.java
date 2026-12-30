/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

/**
 * A position selector, compiled from one token of a selector. One of three shapes:
 *
 * <ul>
 *   <li>{@link Name} — the member with the given name, or the map key with the given key (raw, unescaped,
 *       exactly as written in the selector);</li>
 *   <li>{@link Index} — the array/repeated item at the index (non-negative);</li>
 *   <li>{@link Wildcard} — every member, key or item at this position.</li>
 * </ul>
 *
 * <p>The {@code #number} family of segments is reserved and rejected at compile time in this version, so no
 * {@code Selector} ever spells one.</p>
 */
public sealed interface Selector {

    /**
     * The member / key with the given (raw, unescaped) name.
     *
     * @param value the name; may contain any characters, may be empty
     */
    record Name(String value) implements Selector {
        public Name {
            if (value == null) {
                throw new NullPointerException("value");
            }
        }
    }

    /**
     * The array/repeated item at the given index.
     *
     * @param index the item position; {@code >= 0}
     */
    record Index(int index) implements Selector {
        public Index {
            if (index < 0) {
                throw new IllegalArgumentException("index must be non-negative: " + index);
            }
        }
    }

    /**
     * Every member, key or item at this position.
     */
    record Wildcard() implements Selector {}
}
