/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;

import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;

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

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A schema fetched from the registry, compiled once and ready to validate payloads. Instances are immutable
 * and safe to share across threads.
 *
 * <p>Compilation happens at fetch time, not at record time:</p>
 * <ul>
 *   <li>{@code AVRO} — the schema is parsed with {@code Schema.Parser} (Avro schemas are not thread-safe to
 *       parse through a shared parser, so one is created per call);</li>
 *   <li>{@code JSON} — the document is parsed strictly (trailing tokens rejected), its dialect is taken from
 *       the {@code $schema} keyword (defaulting to 2020-12 when absent; an unrecognised {@code $schema} fails
 *       compilation), and the schema is compiled against a {@code JsonSchemaFactory} whose loader refuses
 *       every external resource — <em>no outbound requests are ever made to resolve remote {@code $ref}s</em>.
 *       A registry-served schema with a remote ref fails at use time as a content failure.</li>
 * </ul>
 *
 * <p>Content problems — an unparseable Avro schema, an unparseable JSON Schema document, an unrecognised
 * {@code $schema}, a registry body that is not JSON — are {@link RegistryContentException} (permanent).
 * Reachability problems are {@code RegistryUnavailableException} (temporary) and never surface here; this
 * class does no I/O.</p>
 *
 * <p>The full {@link Type#UNSUPPORTED} case carries the raw schema type string so error messages can name
 * it (e.g. PROTOBUF) without a registry round-trip.</p>
 */
public final class SchemaEntry {

    /** The schema type, as the registry reported it (the {@code schemaType} member of the fetch response). */
    public enum Type {
        AVRO,
        JSON,
        /** A schema type this project does not support (e.g. PROTOBUF). */
        UNSUPPORTED
    }

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final Type type;
    private final String rawSchemaType;
    private final int schemaId;
    private final @Nullable Schema avroSchema;
    private final @Nullable JsonSchema jsonSchema;

    private SchemaEntry(Type type, String rawSchemaType, int schemaId,
                        @Nullable Schema avroSchema, @Nullable JsonSchema jsonSchema) {
        this.type = type;
        this.rawSchemaType = rawSchemaType;
        this.schemaId = schemaId;
        this.avroSchema = avroSchema;
        this.jsonSchema = jsonSchema;
    }

    /**
     * A placeholder for a schema type this project does not support; validation helpers reject it with a
     * content failure naming the type.
     * @param schemaId the registry id of the schema
     * @param rawSchemaType the schema type string the registry reported (never null)
     * @return the unsupported entry (never null)
     */
    public static SchemaEntry unsupported(int schemaId, String rawSchemaType) {
        return new SchemaEntry(Type.UNSUPPORTED, Objects.requireNonNull(rawSchemaType, "rawSchemaType"),
                schemaId, null, null);
    }

    /**
     * Parses an Avro schema document.
     * @param schemaId the registry id of the schema
     * @param schemaString the schema document (never null)
     * @return the entry (never null)
     * @throws RegistryContentException if the document is not a parseable Avro schema
     */
    public static SchemaEntry avro(int schemaId, String schemaString) {
        Objects.requireNonNull(schemaString, "schemaString must not be null");
        final Schema schema;
        try {
            schema = new Schema.Parser().parse(schemaString);
        }
        catch (SchemaParseException e) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a parseable Avro schema: " + e.getMessage(), e);
        }
        return new SchemaEntry(Type.AVRO, "AVRO", schemaId, schema, null);
    }

    /**
     * Parses and compiles a JSON Schema document. The dialect is read from the {@code $schema} keyword
     * (defaulting to 2020-12 when absent); the compiled schema cannot fetch remote {@code $ref}s — the
     * factory's loader refuses every external resource.
     * @param schemaId the registry id of the schema
     * @param schemaString the schema document (never null)
     * @return the entry (never null)
     * @throws RegistryContentException if the document is not parseable JSON, its {@code $schema} is
     * unrecognised, or the schema does not compile
     */
    public static SchemaEntry json(int schemaId, String schemaString) {
        Objects.requireNonNull(schemaString, "schemaString must not be null");
        final JsonNode schemaNode;
        try {
            schemaNode = MAPPER.readTree(schemaString);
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
        final JsonSchema jsonSchema;
        try {
            JsonSchemaFactory factory = JsonSchemaFactory.getInstance(version,
                    builder -> builder.schemaLoaders(loaders -> loaders.add(DisallowSchemaLoader.getInstance())));
            jsonSchema = factory.getSchema(schemaNode);
        }
        catch (RuntimeException e) {
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a compilable JSON Schema document: " + e.getMessage(), e);
        }
        return new SchemaEntry(Type.JSON, "JSON", schemaId, null, jsonSchema);
    }

    /**
     * The schema type, as the registry reported it.
     * @return the type (never null)
     */
    public Type type() {
        return type;
    }

    /**
     * The schema type string the registry reported (e.g. {@code "AVRO"}, {@code "PROTOBUF"}).
     * @return the raw schema type (never null)
     */
    public String rawSchemaType() {
        return rawSchemaType;
    }

    /**
     * The registry id of the schema.
     * @return the id
     */
    public int schemaId() {
        return schemaId;
    }

    /**
     * The parsed Avro schema, or {@code null} when {@link #type()} is not {@link Type#AVRO}. Compiled
     * schemas are shared, effectively immutable objects; consumers must not mutate them.
     * @return the Avro schema, or null
     */
    @SuppressFBWarnings("EI_EXPOSE_REP") // deliberate: compiled schemas are shared, effectively immutable
    public @Nullable Schema avroSchema() {
        return avroSchema;
    }

    /**
     * The compiled JSON Schema, or {@code null} when {@link #type()} is not {@link Type#JSON}. Compiled
     * schemas are shared, effectively immutable objects; consumers must not mutate them.
     * @return the compiled schema, or null
     */
    @SuppressFBWarnings("EI_EXPOSE_REP") // deliberate: compiled schemas are shared, effectively immutable
    public @Nullable JsonSchema jsonSchema() {
        return jsonSchema;
    }
}
