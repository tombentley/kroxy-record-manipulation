/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import java.util.Objects;

/**
 * A permanent failure: the failure is attributable to the record or to the step itself — a malformed payload,
 * a violation of the step's configuration. Retrying with the same input will not help.
 *
 * <p>What the filter does with a permanent failure today: the record is failed (under {@code fail}), or the
 * record is answered with {@code INVALID_RECORD} under the {@code respond} policy (produce flows; siblings on
 * fetch deliver normally). Whether and how a flow retries or backs off temporary failures is the filter's
 * policy to make later, not this step's concern.</p>
 *
 * <p>Plugins may subclass this class to add structure of their own (a more precise type, extra accessors);
 * the categorisation is preserved by the machinery. A subclass must not change what the type means.</p>
 */
public non-sealed class PermanentTransformException extends TransformException {

    /**
     * Creates a permanent failure with the given message.
     * @param message what went wrong (never null)
     * @throws NullPointerException if {@code message} is null
     */
    public PermanentTransformException(String message) {
        super(Objects.requireNonNull(message, "message"), null);
    }

    /**
     * Creates a permanent failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public PermanentTransformException(String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message"), Objects.requireNonNull(cause, "cause"));
    }
}
