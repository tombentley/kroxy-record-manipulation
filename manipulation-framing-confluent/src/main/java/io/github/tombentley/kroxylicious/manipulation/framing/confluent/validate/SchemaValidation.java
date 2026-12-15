/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaException;
import com.networknt.schema.ValidationMessage;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

/**
 * Validation helpers shared by everything in the Confluent framing family — the enforcer today, the framed
 * codecs and any future framed plugin. One copy of each rule, used by every caller:
 *
 * <ul>
 *   <li><strong>Avro</strong> — decode with {@link GenericDatumReader} constructed per call (it is not
 *       thread-safe to share); the payload must decode to exhaustion, or the trailing bytes are a
 *       conformance failure;</li>
 *   <li><strong>JSON</strong> — parse with {@code FAIL_ON_TRAILING_TOKENS}; validate against the compiled
 *       schema (2020-12 dialect default, remote {@code $ref}s never fetched — see
 *       {@code JsonSchemaCompiler}); a payload that does not validate is a conformance failure;</li>
 *   <li><strong>unusable entries</strong> — an entry with no compiled artifact (an unknown raw schema type)
 *       is a content failure, not a conformance failure (retrying with the same input will not help).</li>
 * </ul>
 *
 * <p>Both styles are offered, deliberately — callers pick:</p>
 * <ul>
 *   <li>{@link #validateAvro} / {@link #validateJson} return the list of problems; empty means the payload
 *       conforms. Wrong-kind entries and entries with no compiled artifact still throw — those are
 *       usage/content failures, not conformance outcomes;</li>
 *   <li>{@link #requireAvroConforms} / {@link #requireJsonConforms} do the same check and throw
 *       {@link RegistryContentException} (permanent) when anything is wrong.</li>
 * </ul>
 *
 * <p>These helpers are the built-in AVRO/JSON pair. They do no I/O. Attribute the failure at the call site
 * (the enforcer knows the record member; a codec knows the id it was asked to decode).</p>
 */
public final class SchemaValidation {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private SchemaValidation() {
    }

    /**
     * Decode-validates a payload against the entry's Avro schema. The decode discards values as it goes —
     * ordering of fields is what matters, not materializing the record.
     * @param entry the compiled schema (never null); must carry an Avro artifact (see {@code AvroSchemaCompiler})
     * @param payload the serialized payload, positioned anywhere (never null)
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry an Avro artifact
     * @throws RegistryContentException if {@code entry} carries no compiled artifact
     */
    public static List<String> validateAvro(SchemaEntry entry, ByteBuffer payload) {
        Schema schema = requireArtifact(entry, Schema.class, "Avro");
        Objects.requireNonNull(payload, "payload must not be null");
        byte[] bytes = toBytes(payload);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        try {
            GenericDatumReader<Object> reader = new GenericDatumReader<>(schema);
            reader.read(null, decoder);
        }
        catch (IOException | RuntimeException e) {
            return List.of("does not conform to AVRO schema id " + entry.schemaId() + ": " + rootMessage(e));
        }
        int trailing = decoder.remainingBytes();
        if (trailing > 0) {
            return List.of("does not conform to AVRO schema id " + entry.schemaId()
                    + ": " + trailing + " trailing byte(s) after the value");
        }
        return List.of();
    }

    /**
     * Validates a payload against the entry's JSON Schema.
     * @param entry the compiled schema (never null); must carry a JSON artifact (see {@code JsonSchemaCompiler})
     * @param payload the serialized payload, positioned anywhere (never null)
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry a JSON artifact
     * @throws RegistryContentException if {@code entry} carries no compiled artifact
     */
    public static List<String> validateJson(SchemaEntry entry, ByteBuffer payload) {
        JsonSchema jsonSchema = requireArtifact(entry, JsonSchema.class, "JSON");
        Objects.requireNonNull(payload, "payload must not be null");
        byte[] bytes = toBytes(payload);
        final JsonNode document;
        try {
            document = MAPPER.readTree(bytes);
        }
        catch (IOException | RuntimeException e) {
            return List.of("does not conform to JSON schema id " + entry.schemaId() + ": is not JSON: " + rootMessage(e));
        }
        if (document == null || document.isMissingNode()) {
            return List.of("does not conform to JSON schema id " + entry.schemaId() + ": is not JSON (empty document)");
        }
        final List<ValidationMessage> errors;
        try {
            errors = List.copyOf(jsonSchema.validate(document));
        }
        catch (JsonSchemaException e) {
            // e.g. a remote $ref — never fetched, fails closed here
            return List.of("does not conform to JSON schema id " + entry.schemaId()
                    + ": schema could not be applied: " + rootMessage(e));
        }
        return errors.stream()
                .map(message -> "does not conform to JSON schema id " + entry.schemaId() + ": " + message.getMessage())
                .collect(Collectors.toList());
    }

    /**
     * {@link #validateAvro}, throwing on any problem.
     * @param entry the compiled schema (never null); must carry an Avro artifact
     * @param payload the serialized payload (never null)
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no compiled artifact
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry an Avro artifact
     */
    public static void requireAvroConforms(SchemaEntry entry, ByteBuffer payload) {
        throwIfErrors(validateAvro(entry, payload));
    }

    /**
     * {@link #validateJson}, throwing on any problem.
     * @param entry the compiled schema (never null); must carry a JSON artifact
     * @param payload the serialized payload (never null)
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no compiled artifact
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry a JSON artifact
     */
    public static void requireJsonConforms(SchemaEntry entry, ByteBuffer payload) {
        throwIfErrors(validateJson(entry, payload));
    }

    private static <T> T requireArtifact(SchemaEntry entry, Class<T> artifactType, String what) {
        Objects.requireNonNull(entry, "entry must not be null");
        if (!entry.isCompiled()) {
            throw new RegistryContentException("schema id " + entry.schemaId() + " is of type " + entry.rawSchemaType()
                    + ", which is not supported (supported: AVRO, JSON)");
        }
        try {
            return entry.compiledAs(artifactType);
        }
        catch (RegistryContentException e) {
            throw new IllegalArgumentException(
                    "schema id " + entry.schemaId() + " is of type " + entry.rawSchemaType()
                            + ", which did not compile to an " + what + " artifact",
                    e);
        }
    }

    private static void throwIfErrors(List<String> problems) {
        if (!problems.isEmpty()) {
            throw new RegistryContentException(String.join("; ", problems));
        }
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        return bytes;
    }

    private static String rootMessage(Throwable e) {
        String message = e.getMessage();
        return message != null ? message : e.getClass().getSimpleName();
    }
}
