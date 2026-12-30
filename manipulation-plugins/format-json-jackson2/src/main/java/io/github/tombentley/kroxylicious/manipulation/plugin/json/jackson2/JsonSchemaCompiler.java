/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.util.Objects;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

/**
 * The built-in compiler for registry-served {@code JSON} schemas: strict-parses the schema document, takes the
 * dialect from the {@code $schema} keyword (defaulting to 2020-12 when absent; an unrecognised {@code $schema}
 * fails compilation), and produces a {@link JsonSchemaParser} — one object owning parse and schema check,
 * consumed by the pipeline as a {@code PayloadParser<JsonNode>} head step. The {@code SchemaRegistry} and its
 * loader are created per compilation; the loader refuses every external resource — <em>no outbound requests are
 * ever made to resolve remote {@code $ref}s</em>, at compile time or at validation time — so a registry-served
 * schema with a remote ref fails closed, as data.
 *
 * <p>The artifact is effectively immutable and safe to share across threads. Compilation happens at fetch time,
 * never at record time; failure messages carry the schema's id description only, never the schema text.</p>
 */
@Plugin(configType = JsonSchemaCompilerConfig.class)
public final class JsonSchemaCompiler implements SchemaCompiler {

    private static final ObjectMapper MAPPER = FeatureConfigurations.strictMapper(null, null);

    /**
     * Creates the compiler (created by the plugin framework).
     */
    public JsonSchemaCompiler() {
    }

    @Override
    public String rawSchemaType() {
        return "JSON";
    }

    @Override
    public TreeType treeType() {
        return TreeType.Jackson2.INSTANCE;
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        Objects.requireNonNull(schemaText, "schemaText must not be null");
        final JsonNode schemaNode = readSchemaDocument(key, schemaText);
        try {
            // The dialect is detected internally from the $schema keyword; absent, the 2020-12 default applies;
            // unrecognised, getSchema throws and the document is a content failure. A fresh registry per
            // compilation keeps the compiler confined; compilation is rare (per id + flavor, at fetch time).
            SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
            Schema schema = registry.getSchema(schemaNode);
            return new JsonSchemaParser(schema);
        }
        catch (RuntimeException e) {
            throw new RegistryContentException(
                    "schema " + key.toString() + " is not a compilable JSON Schema document", e);
        }
    }

    private static JsonNode readSchemaDocument(SchemaId key, String schemaText) {
        final JsonNode schemaNode;
        try {
            schemaNode = MAPPER.readTree(schemaText);
        }
        catch (JacksonException | RuntimeException | StackOverflowError e) {
            throw new RegistryContentException(
                    "schema " + key.toString() + " is not a parseable JSON Schema document", e);
        }
        if (schemaNode == null || schemaNode.isMissingNode()) {
            throw new RegistryContentException(
                    "schema " + key.toString() + " is not a parseable JSON Schema document (empty document)");
        }
        return schemaNode;
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        if (!(boundConfig instanceof JsonSchemaCompilerConfig)) {
            throw new IllegalArgumentException(
                    "JsonSchemaCompiler expects a JsonSchemaCompilerConfig, got: " + boundConfig);
        }
        return new JsonWiring();
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        if (!(initialization instanceof JsonWiring)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        return new JsonSchemaCompiler();
    }

    private record JsonWiring() implements CompilerInitialization {}
}
