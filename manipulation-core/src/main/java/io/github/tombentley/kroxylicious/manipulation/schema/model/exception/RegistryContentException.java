/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model.exception;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

/**
 * A content failure: something about the bytes is unusable — a schema the registry holds that cannot be
 * parsed or compiled, or a payload that does not conform to a schema. Retrying with the same input will
 * not help.
 *
 * <p>This is the shared permanent case for everything the registry family does with bytes that are not
 * about reachability: unusable registry content (an unparseable or uncompilable schema; a 2xx body that is
 * not JSON, or that carries no textual {@code schema} member; a non-404 4xx — the registry client maps those
 * here), and payload/schema conformance failures (see the parse-and-check channel,
 * {@code spi.payload.PayloadParser}). Transport failures — the registry could not be reached, or answered
 * with a 5xx or other transient status — are {@link RegistryUnavailableException}, never this type.</p>
 *
 * <p>The machinery preserves the categorisation (permanent); callers map it onto their own policies
 * (record failure, {@code INVALID_RECORD} under a produce-side {@code respond}). Subclassing this class to
 * add structure is additive and legal; a subclass must not change what the type means.</p>
 */
public class RegistryContentException extends PermanentTransformException {

    /**
     * Creates a content failure with the given message.
     * @param message what went wrong (never null)
     * @throws NullPointerException if {@code message} is null
     */
    public RegistryContentException(String message) {
        super(Objects.requireNonNull(message, "message"));
    }

    /**
     * Creates a content failure with the given message and cause.
     * @param message what went wrong (never null)
     * @param cause the underlying failure (never null)
     * @throws NullPointerException if {@code message} or {@code cause} is null
     */
    public RegistryContentException(String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message"), Objects.requireNonNull(cause, "cause"));
    }
}
