/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;

/**
 * A registry-backed codec was asked to {@code read} an id whose schema is not resolved (yet). The codec
 * cannot block to fetch it — codecs never wait on the network — so the read fails fast with this signal and
 * the enclosing plugin (or {@code Chain}) is expected to fetch the schema asynchronously, prime it, and
 * retry the read once.
 *
 * <p>Temporary: the id may well be resolvable on the retry. Carries the id the codec was asked to decode,
 * so the enclosing machinery knows which schema to fetch.</p>
 */
public class SchemaResolvingException extends TemporaryTransformException {

    private final int schemaId;

    /**
     * Creates a cold-id signal for the given schema id.
     * @param schemaId the id the codec was asked to decode
     */
    public SchemaResolvingException(int schemaId) {
        super("schema id " + schemaId + " is not resolved");
        this.schemaId = schemaId;
    }

    /**
     * Creates a cold-id signal for the given schema id with a detail message.
     * @param schemaId the id the codec was asked to decode
     * @param message what else the caller wants to add (never null)
     * @throws NullPointerException if {@code message} is null
     */
    public SchemaResolvingException(int schemaId, String message) {
        super(Objects.requireNonNull(message, "message"));
        this.schemaId = schemaId;
    }

    /**
     * Creates a cold-id signal for the given schema id with a cause.
     * @param schemaId the id the codec was asked to decode
     * @param cause the underlying failure (never null)
     * @throws NullPointerException if {@code cause} is null
     */
    public SchemaResolvingException(int schemaId, Throwable cause) {
        super("schema id " + schemaId + " is not resolved", Objects.requireNonNull(cause, "cause"));
        this.schemaId = schemaId;
    }

    /**
     * The id the codec was asked to decode.
     * @return the schema id from the record's wire framing
     */
    public int schemaId() {
        return schemaId;
    }
}
