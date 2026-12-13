/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersionDetector;

/**
 * A schema fetched from the registry, compiled once and ready to validate payloads.
 * Instances are immutable and safe to share across threads.
 */
final class SchemaEntry {

    enum Type {
        AVRO,
        JSON,
        /** A schema type this project does not support (e.g. PROTOBUF). */
        UNSUPPORTED
    }

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Type type;
    private final String rawSchemaType;
    private final int schemaId;
    private final Schema avroSchema;
    private final JsonSchema jsonSchema;

    private SchemaEntry(Type type, String rawSchemaType, int schemaId, Schema avroSchema, JsonSchema jsonSchema) {
        this.type = type;
        this.rawSchemaType = rawSchemaType;
        this.schemaId = schemaId;
        this.avroSchema = avroSchema;
        this.jsonSchema = jsonSchema;
    }

    static SchemaEntry unsupported(int schemaId, String rawSchemaType) {
        return new SchemaEntry(Type.UNSUPPORTED, rawSchemaType, schemaId, null, null);
    }

    static SchemaEntry avro(int schemaId, String schemaString) {
        final Schema schema;
        try {
            schema = new Schema.Parser().parse(schemaString);
        }
        catch (SchemaParseException e) {
            throw new RegistryUnavailableException(
                    "schema id " + schemaId + " is not a parseable Avro schema: " + e.getMessage(), e);
        }
        return new SchemaEntry(Type.AVRO, "AVRO", schemaId, schema, null);
    }

    static SchemaEntry json(int schemaId, String schemaString) {
        final JsonNode schemaNode;
        try {
            schemaNode = MAPPER.readTree(schemaString);
        }
        catch (Exception e) {
            throw new RegistryUnavailableException(
                    "schema id " + schemaId + " is not a parseable JSON Schema document: " + e.getMessage(), e);
        }
        final JsonSchema jsonSchema;
        try {
            JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersionDetector.detect(schemaNode));
            jsonSchema = factory.getSchema(schemaNode);
        }
        catch (RuntimeException e) {
            throw new RegistryUnavailableException(
                    "schema id " + schemaId + " is not a compilable JSON Schema document: " + e.getMessage(), e);
        }
        return new SchemaEntry(Type.JSON, "JSON", schemaId, null, jsonSchema);
    }

    Type type() {
        return type;
    }

    String rawSchemaType() {
        return rawSchemaType;
    }

    int schemaId() {
        return schemaId;
    }

    org.apache.avro.Schema avroSchema() {
        return avroSchema;
    }

    JsonSchema jsonSchema() {
        return jsonSchema;
    }
}
