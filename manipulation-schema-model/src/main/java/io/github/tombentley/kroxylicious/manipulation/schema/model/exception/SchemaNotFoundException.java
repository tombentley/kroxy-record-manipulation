/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model.exception;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

/**
 * The registry does not have a schema with the requested id (HTTP 404). Well-formed "not registered":
 * permanent — schema ids are immutable, so retrying with the same id will not find one. Carries no HTTP
 * detail beyond the id; the registry client is the only source of instances.
 *
 * <p>Its own type, so callers can tell a miss from an outage or broken content without inspecting
 * messages; a subclass of {@link PermanentTransformException}, so the machinery categorises it as
 * permanent like any other.</p>
 */
public class SchemaNotFoundException extends PermanentTransformException {

    private final SchemaId schemaId;

    /**
     * Creates the failure for the given schema id.
     * @param schemaId the id the registry does not have (never null)
     * @throws NullPointerException if {@code schemaId} is null
     */
    public SchemaNotFoundException(SchemaId schemaId) {
        super(Objects.requireNonNull(schemaId, "schemaId").describe() + " is not registered in the schema registry");
        this.schemaId = schemaId;
    }

    /**
     * The id the registry does not have.
     * @return the schema id from the record's wire framing (never null)
     */
    public SchemaId schemaId() {
        return schemaId;
    }
}
