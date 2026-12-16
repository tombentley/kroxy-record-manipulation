/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaException;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.SpecVersionDetector;
import com.networknt.schema.resource.DisallowSchemaLoader;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

/**
 * The built-in compiler for {@code JSON}: parses the document strictly (trailing tokens rejected), takes the
 * dialect from the {@code $schema} keyword (defaulting to 2020-12 when absent; an unrecognised {@code $schema}
 * fails compilation), and compiles against a {@code JsonSchemaFactory} whose loader refuses every external
 * resource — <em>no outbound requests are ever made to resolve remote {@code $ref}s</em>. A registry-served
 * schema with a remote ref fails at use time as a content failure.
 *
 * <p>The artifact is a compiled {@link JsonSchema}, effectively immutable and safe to share across threads.</p>
 */
public final class JsonSchemaCompiler implements SchemaCompiler {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    @Override
    public String rawSchemaType() {
        return "JSON";
    }

    @Override
    public Object compile(int schemaId, String schemaText) {
        Objects.requireNonNull(schemaText, "schemaText must not be null");
        final JsonNode schemaNode;
        try {
            schemaNode = MAPPER.readTree(schemaText);
        }
        catch (Exception e) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a parseable JSON Schema document: " + e.getMessage(), e);
        }
        if (schemaNode == null || schemaNode.isMissingNode()) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a parseable JSON Schema document (empty document)");
        }
        final SpecVersion.VersionFlag version;
        try {
            version = SpecVersionDetector.detectOptionalVersion(schemaNode, true)
                    .orElse(SpecVersion.VersionFlag.V202012);
        }
        catch (JsonSchemaException e) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a usable JSON Schema document: " + e.getMessage(), e);
        }
        try {
            JsonSchemaFactory factory = JsonSchemaFactory.getInstance(version,
                    builder -> builder.schemaLoaders(loaders -> loaders.add(DisallowSchemaLoader.getInstance())));
            return factory.getSchema(schemaNode);
        }
        catch (RuntimeException e) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a compilable JSON Schema document: " + e.getMessage(), e);
        }
    }
}
