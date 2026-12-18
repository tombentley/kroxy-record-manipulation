/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.util.Objects;

/**
 * One problem found with a member's payload, carried by {@link Result.Problems}. A problem is data, not an
 * exception: it travels on the result channel so the pipeline can attribute it to the producing stage, bound
 * it, and report it.
 *
 * <p>The components are: a machine-usable {@code code} (a token for logs and attribution, never a metrics
 * label), a {@code locator} pinning where in the payload the problem is (RFC 6901 for JSON, {@code /} for
 * Avro — opaque to the engine), and a human-legible {@code message}.</p>
 *
 * <p>Nulls are rejected. Note that a problem may embed payload-derived content: the bounds and
 * control-character escaping this type will apply (truncation of each component, escaping CR/LF and other
 * control characters as lowercase-u-hex sequences) are added by the payload-validation vocabulary plan, not
 * here. Until then, producers must treat problems as potentially sensitive and must not let them reach
 * unbounded log sinks.</p>
 */
public record ValidationProblem(String code, String locator, String message) {

    /**
     * Rejects nulls.
     * @param code a machine-usable problem code (never null)
     * @param locator where in the payload the problem is (never null)
     * @param message a human-legible description (never null)
     */
    public ValidationProblem {
        Objects.requireNonNull(code, "code must not be null");
        Objects.requireNonNull(locator, "locator must not be null");
        Objects.requireNonNull(message, "message must not be null");
    }
}
