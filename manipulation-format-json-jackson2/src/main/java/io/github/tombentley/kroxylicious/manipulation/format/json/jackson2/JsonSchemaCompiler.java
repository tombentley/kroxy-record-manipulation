/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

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

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

/**
 * The built-in compiler for {@code JSON}: parses the document strictly (trailing tokens rejected), takes the
 * dialect from the {@code $schema} keyword (defaulting to 2020-12 when absent; an unrecognised {@code $schema}
 * fails compilation), and compiles against a {@code JsonSchemaFactory} whose loader refuses every external
 * resource — <em>no outbound requests are ever made to resolve remote {@code $ref}s</em>. A registry-served
 * schema with a remote ref fails at use time as a content failure.
 *
 * <p>The artifact is a compiled {@link JsonSchema}, effectively immutable and safe to share across threads.</p>
 *
 * <p>Transitional: this is the legacy compiler, relocated when the framing module dropped networknt. The JSON
 * format plan recasts it — its artifact becomes a {@code PayloadParser<JsonNode>} (strict parse shared with
 * the codec's parse path, {@code StreamReadConstraints}, per-call fail-fast) and pins networknt to the latest
 * 2.x; the raw type ({@code JSON}) and the tree token ({@code jackson2}) survive that recast unchanged.
 * Nothing else here is stable. Note the dialect set is whatever the pinned networknt detects — the networknt
 * upgrade lands with the recast, not here.</p>
 */
@Plugin(configType = JsonSchemaCompilerConfig.class)
public final class JsonSchemaCompiler implements SchemaCompiler {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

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
        final JsonNode schemaNode;
        try {
            schemaNode = MAPPER.readTree(schemaText);
        }
        catch (Exception e) {
            throw new RegistryContentException(
                    "schema " + key.describe() + " is not a parseable JSON Schema document: " + e.getMessage(), e);
        }
        if (schemaNode == null || schemaNode.isMissingNode()) {
            throw new RegistryContentException(
                    "schema " + key.describe() + " is not a parseable JSON Schema document (empty document)");
        }
        final SpecVersion.VersionFlag version;
        try {
            version = SpecVersionDetector.detectOptionalVersion(schemaNode, true)
                    .orElse(SpecVersion.VersionFlag.V202012);
        }
        catch (JsonSchemaException e) {
            throw new RegistryContentException(
                    "schema " + key.describe() + " is not a usable JSON Schema document: " + e.getMessage(), e);
        }
        try {
            JsonSchemaFactory factory = JsonSchemaFactory.getInstance(version,
                    builder -> builder.schemaLoaders(loaders -> loaders.add(DisallowSchemaLoader.getInstance())));
            return factory.getSchema(schemaNode);
        }
        catch (RuntimeException e) {
            throw new RegistryContentException(
                    "schema " + key.describe() + " is not a compilable JSON Schema document: " + e.getMessage(), e);
        }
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
