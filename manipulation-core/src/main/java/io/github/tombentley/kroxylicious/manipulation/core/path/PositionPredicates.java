/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

/**
 * The one {@link PositionPredicate} implementation every compiled program carries in this version: accepts
 * everything. Nothing outside this package can mint a different one — the seam exists in the compiled program
 * so that a definition-time predicate can be introduced later without changing the binding contract.
 */
final class PositionPredicates {

    /**
     * The accept-everything predicate; never null.
     */
    static final PositionPredicate ACCEPT_ALL = position -> true;

    private PositionPredicates() {
    }
}
