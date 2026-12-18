/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.validate;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaException;
import com.networknt.schema.ValidationMessage;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

/**
 * JSON decode/validate helpers — transitional. The JSON format plan recasts the {@code JSON} compiler's
 * artifact as a {@code PayloadParser<JsonNode>} (strict parse shared with the codec's parse path, fail-fast
 * per call, bounded problems); this class exists so the record-scope enforcer's JSON path keeps applying the
 * same rules while that lands. It is deleted when the enforcer is.
 *
 * <ul>
 *   <li>strict UTF-8 with at most one leading BOM; trailing tokens and duplicate object keys are rejected;</li>
 *   <li>validation against the compiled schema (dialect from {@code $schema}, default 2020-12; remote
 *       {@code $ref}s never fetched — see {@code JsonSchemaCompiler});</li>
 *   <li>an entry with no {@code jackson2} flavor (an unknown raw type, or a flavor that failed to compile at
 *       fetch time) is a content failure, not a conformance failure (retrying with the same input will not
 *       help).</li>
 * </ul>
 *
 * <p>Both styles are offered, deliberately — callers pick:</p>
 * <ul>
 *   <li>{@link #validateJson} returns the list of problems; empty means the payload conforms. Entries with
 *       no JSON artifact still throw — those are usage/content failures, not conformance outcomes;</li>
 *   <li>{@link #requireJsonConforms} does the same check and throws {@link RegistryContentException}
 *       (permanent) when anything is wrong.</li>
 * </ul>
 */
public final class JsonValidation {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private JsonValidation() {
    }

    /**
     * Validates a payload against the entry's JSON Schema. The payload must be UTF-8 (a single leading UTF-8
     * BOM is tolerated); it is parsed with trailing tokens and duplicate keys rejected.
     *
     * @param entry the compiled schema (never null); must carry a {@code jackson2} artifact
     * @param payload the serialized payload, positioned anywhere (never null)
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws RegistryContentException if {@code entry} carries no {@code jackson2} flavor (fail closed)
     */
    public static List<String> validateJson(SchemaEntry entry, ByteBuffer payload) {
        JsonSchema jsonSchema = requireArtifact(entry);
        Objects.requireNonNull(payload, "payload must not be null");
        byte[] bytes = toBytes(payload);
        final JsonNode document;
        try {
            document = MAPPER.readTree(decodeUtf8(bytes));
        }
        catch (Exception e) {
            return List.of("does not conform to JSON schema " + entry.schemaId().describe() + ": is not JSON: " + rootMessage(e));
        }
        if (document == null || document.isMissingNode()) {
            return List.of("does not conform to JSON schema " + entry.schemaId().describe() + ": is not JSON (empty document)");
        }
        final List<ValidationMessage> errors;
        try {
            errors = List.copyOf(jsonSchema.validate(document));
        }
        catch (JsonSchemaException e) {
            // e.g. a remote $ref — never fetched, fails closed here
            return List.of("does not conform to JSON schema " + entry.schemaId().describe()
                    + ": schema could not be applied: " + rootMessage(e));
        }
        return errors.stream()
                .map(message -> "does not conform to JSON schema " + entry.schemaId().describe() + ": " + message.getMessage())
                .collect(Collectors.toList());
    }

    /**
     * {@link #validateJson}, throwing on any problem.
     *
     * @param entry the compiled schema (never null); must carry a {@code jackson2} artifact
     * @param payload the serialized payload (never null)
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no {@code jackson2} flavor
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     */
    public static void requireJsonConforms(SchemaEntry entry, ByteBuffer payload) {
        throwIfErrors(validateJson(entry, payload));
    }

    private static JsonSchema requireArtifact(SchemaEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        return entry.compiledAs(JsonSchema.class, TreeType.Jackson2.INSTANCE);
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

    /**
     * Strictly decodes UTF-8, tolerating a single leading BOM. Anything else fails with {@link
     * IllegalArgumentException}.
     */
    private static String decodeUtf8(byte[] bytes) {
        int offset = bytes.length >= 3 && bytes[0] == (byte) 0xEF && bytes[1] == (byte) 0xBB && bytes[2] == (byte) 0xBF ? 3 : 0;
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, offset, bytes.length - offset))
                    .toString();
        }
        catch (CharacterCodingException e) {
            throw new IllegalArgumentException("not valid UTF-8: " + e.getMessage(), e);
        }
    }

    private static String rootMessage(Throwable e) {
        String message = e.getMessage();
        return message != null ? message : e.getClass().getSimpleName();
    }
}
