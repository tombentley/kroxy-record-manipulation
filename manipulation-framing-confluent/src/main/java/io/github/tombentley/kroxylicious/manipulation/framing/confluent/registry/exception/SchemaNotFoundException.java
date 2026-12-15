/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception;

/**
 * The registry does not have a schema with the requested id (HTTP 404). Carries no HTTP detail;
 * the registry client is the only source of instances.
 */
public class SchemaNotFoundException extends RuntimeException {

    /**
     * Creates the failure for the given schema id.
     * @param schemaId the id the registry does not have
     */
    public SchemaNotFoundException(int schemaId) {
        super("schema id " + schemaId + " is not registered in the schema registry");
    }
}
