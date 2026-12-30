/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

/**
 * An internal accept/reject seam for candidate positions, consulted by a binding before it delivers a
 * {@link Match} — "accept this candidate position?".
 *
 * <p>This is not public API in any meaningful sense: the module is internal, unfrozen, and this interface may
 * change or disappear at any time. It exists so that a definition-time predicate (the demand-gated
 * {@code where:} predicate seam) can be introduced later without redesigning the binding contract. In this
 * version a compiled program always carries a predicate that accepts everything; no configuration produces
 * anything else, and no plugin may rely on one existing.</p>
 *
 * @param position the format's position object, exactly as the binding delivers it in
 *        {@link Match#position()} (never {@code null})
 * @return {@code true} to deliver a {@link Match} for the position, {@code false} to skip it silently
 */
@FunctionalInterface
public interface PositionPredicate {

    /**
     * Accepts or rejects a candidate position.
     */
    boolean accept(Object position);
}
