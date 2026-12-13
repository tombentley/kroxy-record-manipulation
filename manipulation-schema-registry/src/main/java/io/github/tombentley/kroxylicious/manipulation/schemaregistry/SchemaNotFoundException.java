/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

/**
 * The registry does not have a schema with the requested id (HTTP 404). Carries no HTTP detail;
 * the registry client is the only source of instances.
 */
final class SchemaNotFoundException extends RuntimeException {

    SchemaNotFoundException(int schemaId) {
        super("schema id " + schemaId + " is not registered in the schema registry");
    }
}
