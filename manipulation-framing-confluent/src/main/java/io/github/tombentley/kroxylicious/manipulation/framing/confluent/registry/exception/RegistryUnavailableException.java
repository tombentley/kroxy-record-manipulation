/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;

/**
 * The schema registry could not be reached or answered with something unusable or transient — a network
 * failure, a non-success status, an unreadable response body. The record itself is not at fault; retrying
 * later may succeed.
 *
 * <p>This is the shared temporary case for everything about registry <em>reachability</em>. Content problems
 * — a schema the registry holds that cannot be parsed or compiled — are {@link RegistryContentException},
 * permanent; a well-formed "not registered" answer (HTTP 404) is a distinct, permanent signal with its own
 * type in the registry client. This type carries no HTTP detail; the registry client is the only source of
 * instances.</p>
 *
 * <p>The machinery preserves the categorisation (temporary); callers map it onto their own policies (record
 * failure, {@code UNKNOWN_SERVER_ERROR} under a produce-side {@code respond}). Subclassing this class to add
 * structure is additive and legal; a subclass must not change what the type means.</p>
 */
public class RegistryUnavailableException extends TemporaryTransformException {

    /**
     * Creates a temporary registry failure with the given message.
     * @param message what went wrong (never null)
     * @throws NullPointerException if {@code message} is null
     */
    public RegistryUnavailableException(String message) {
        super(Objects.requireNonNull(message, "message"));
    }

    /**
     * Creates a temporary registry failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public RegistryUnavailableException(String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message"), Objects.requireNonNull(cause, "cause"));
    }
}
