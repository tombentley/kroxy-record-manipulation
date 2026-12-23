/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

/**
 * The SPI a check engine implements — format-agnostic, engine-agnostic. One implementation exists in this
 * release ({@code CelCheck}, the CEL backend); a Java backend is mechanically possible behind the same
 * interface but ships only against a named requirement.
 *
 * <p>Contract:</p>
 * <ul>
 *   <li>Implementations must be thread-safe and effectively stateless: checks are evaluated concurrently,
 *       one per matched position per record.</li>
 *   <li>Implementations must not throw for an unevaluable or failing check. Evaluation problems — an
 *       engine exception, a non-boolean result, a resource exhaustion — return {@link CheckOutcome.Fail}
 *       with a static detail. The pipeline's catch-all would turn a throw into a permanent failure anyway;
 *       the contract keeps the failure's shape and attribution under the implementation's control.</li>
 *   <li>Implementations must not mutate the context, the value, or the document. There is no fix-up mode.</li>
 *   <li>Implementations must be compiled at configuration or artifact-build time; per-record work is
 *       evaluation only, never compilation.</li>
 * </ul>
 */
public interface Check {

    /**
     * Evaluates the check against one matched position.
     *
     * @param context the matched position and the whole document (never null)
     * @return the outcome; never null
     */
    CheckOutcome check(CheckContext context);
}
