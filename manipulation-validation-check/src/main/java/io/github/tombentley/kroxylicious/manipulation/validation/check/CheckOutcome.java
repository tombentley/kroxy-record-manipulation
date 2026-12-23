/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.Objects;

/**
 * The outcome of one check against one position. Deliberately not a boolean: a boolean cannot carry the
 * static detail an implementation may want to log, and choosing a richer carrier now avoids a wire break
 * later.
 *
 * <p>{@link Fail#staticDetail()} is <em>static</em>: it is fixed text chosen by the check implementation at
 * authoring time, never computed from the record, never interpolated with payload content, never derived from
 * the expression. Callers must not relax that; failure output must stay free of attacker-controlled bytes.
 * Instances are control-character-escaped and bounded at construction.</p>
 */
public sealed interface CheckOutcome {

    int STATIC_DETAIL_LIMIT = 256;

    /**
     * The check holds.
     */
    record Pass() implements CheckOutcome {}

    /**
     * The check does not hold. {@code staticDetail} is static text (bounded, escaped at construction); the
     * operator-facing message is the entry's configured static {@code message}, assembled from the entry, not
     * from this carrier.
     */
    record Fail(String staticDetail) implements CheckOutcome {

        /**
         * Bounds and escapes the detail.
         * @throws NullPointerException if {@code staticDetail} is null
         */
        public Fail {
            Objects.requireNonNull(staticDetail, "staticDetail must not be null");
            staticDetail = Bounds.bounded(staticDetail, STATIC_DETAIL_LIMIT);
        }
    }

    /**
     * The passing outcome.
     */
    Pass PASS = new Pass();

    /**
     * The failing outcome with the given static detail.
     * @param staticDetail static implementation-chosen text (never payload-derived)
     * @return a failing outcome
     */
    static Fail fail(String staticDetail) {
        return new Fail(staticDetail);
    }
}
