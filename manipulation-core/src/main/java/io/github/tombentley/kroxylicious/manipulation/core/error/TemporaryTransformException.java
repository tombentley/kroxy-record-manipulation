/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import java.util.Objects;

/**
 * A temporary failure: the failure is attributable to something the step depends on — a registry, a key
 * service, I/O of any kind. Retrying later may succeed.
 *
 * <p>What the filter does with a temporary failure today: the record is failed (under {@code fail}), or the
 * record is answered with {@code UNKNOWN_SERVER_ERROR} under the {@code respond} policy (produce flows; no
 * {@code recordErrors} are reported, so the client may retry; siblings on fetch deliver normally). Whether and
 * how a flow retries or backs off temporary failures is the filter's policy to make later, not this step's
 * concern.</p>
 *
 * <p>Plugins may subclass this class to add structure of their own (a more precise type, extra accessors);
 * the categorisation is preserved by the machinery. A subclass must not change what the type means.</p>
 */
public non-sealed class TemporaryTransformException extends TransformException {

    /**
     * Creates a temporary failure with the given message.
     * @param message what went wrong (never null)
     * @throws NullPointerException if {@code message} is null
     */
    public TemporaryTransformException(String message) {
        super(Objects.requireNonNull(message, "message"), null);
    }

    /**
     * Creates a temporary failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public TemporaryTransformException(String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message"), Objects.requireNonNull(cause, "cause"));
    }
}
