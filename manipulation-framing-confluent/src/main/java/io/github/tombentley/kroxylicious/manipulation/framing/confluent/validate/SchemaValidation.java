/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.avro.Schema;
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
 *   <li><strong>Avro</strong> — walk the schema with an allocation-free decoder: the payload must decode to
 *       exhaustion, or the trailing bytes are a conformance failure; a payload may not declare more than
 *       <em>maxItems</em> array/map elements in total (a {@code null}-element array encodes in 2 bytes per
 *       block count but pre-sizes an array in a naive reader — the bound here is what keeps a 5-byte payload
 *       from allocating gigabytes);</li>
 *   <li><strong>JSON</strong> — parse as strict UTF-8 with {@code FAIL_ON_TRAILING_TOKENS} and
 *       {@code FAIL_ON_READING_DUP_TREE_KEY} (duplicate keys are rejected, not validated last-writer-wins);
 *       validate against the compiled schema (2020-12 dialect default, remote {@code $ref}s never fetched — see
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
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    /**
     * The default bound on the total number of array/map elements a payload may declare, across all blocks of
     * all arrays and maps in one record. {@code null}-element (zero-byte) blocks would otherwise let a handful
     * of bytes declare unbounded repetitions. Set to {@code 0} on {@link #validateAvro(SchemaEntry, ByteBuffer, long)}
     * to disable the bound (e.g. for benchmarking; the decode itself allocates nothing regardless).
     */
    public static final long DEFAULT_MAX_AVRO_ITEMS = 1_000_000;

    private static final int MAX_AVRO_DEPTH = 1024;

    private SchemaValidation() {
    }

    /**
     * Decode-validates a payload against the entry's Avro schema, bounded by {@link #DEFAULT_MAX_AVRO_ITEMS}.
     * The decode materializes nothing — values are walked and discarded, so no allocation is proportional to
     * the declared (untrusted) repetition counts; ordering of fields is all that matters.
     * @param entry the compiled schema (never null); must carry an Avro artifact (see {@code AvroSchemaCompiler})
     * @param payload the serialized payload, positioned anywhere (never null)
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry an Avro artifact
     * @throws RegistryContentException if {@code entry} carries no compiled artifact
     */
    public static List<String> validateAvro(SchemaEntry entry, ByteBuffer payload) {
        return validateAvro(entry, payload, DEFAULT_MAX_AVRO_ITEMS);
    }

    /**
     * Decode-validates a payload against the entry's Avro schema. The decode materializes nothing; a payload
     * declaring more than {@code maxItems} array/map elements in total fails the check.
     * @param entry the compiled schema (never null); must carry an Avro artifact (see {@code AvroSchemaCompiler})
     * @param payload the serialized payload, positioned anywhere (never null)
     * @param maxItems the bound on total array/map elements across all blocks; zero or negative means no bound
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry an Avro artifact
     * @throws RegistryContentException if {@code entry} carries no compiled artifact
     */
    public static List<String> validateAvro(SchemaEntry entry, ByteBuffer payload, long maxItems) {
        Schema schema = requireArtifact(entry, Schema.class, "Avro");
        Objects.requireNonNull(payload, "payload must not be null");
        byte[] bytes = toBytes(payload);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        ItemBudget budget = new ItemBudget(maxItems);
        try {
            walkAvro(schema, decoder, budget, 0);
        }
        catch (RuntimeException | IOException e) {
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
     * Validates a payload against the entry's JSON Schema. The payload must be UTF-8 (a single leading UTF-8
     * BOM is tolerated); it is parsed with trailing tokens and duplicate keys rejected.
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
            document = MAPPER.readTree(decodeUtf8(bytes));
        }
        catch (Exception e) {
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
     * {@link #validateAvro}, throwing on any problem.
     * @param entry the compiled schema (never null); must carry an Avro artifact
     * @param payload the serialized payload (never null)
     * @param maxItems the bound on total array/map elements; zero or negative means no bound
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no compiled artifact
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws IllegalArgumentException if {@code entry} does not carry an Avro artifact
     */
    public static void requireAvroConforms(SchemaEntry entry, ByteBuffer payload, long maxItems) {
        throwIfErrors(validateAvro(entry, payload, maxItems));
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

    // --- Avro walk: allocation-free structural validation with a bound on declared repetition ---

    /** Signals a conformance failure found while walking the payload; carries a legible reason. */
    private static final class AvroConformance extends RuntimeException {
        private AvroConformance(String message) {
            super(message, null, false, false);
        }
    }

    /** The running budget on array/map elements across the whole payload. */
    private static final class ItemBudget {

        private final long bound;
        private long remaining;

        ItemBudget(long maxItems) {
            this.bound = maxItems <= 0 ? Long.MAX_VALUE : maxItems;
            this.remaining = this.bound;
        }

        void consume(long count, String what) {
            if (count > remaining) {
                throw new AvroConformance("declares more array/map elements than the bound of " + bound + " in " + what);
            }
            remaining -= count;
        }
    }

    private static void walkAvro(Schema schema, BinaryDecoder decoder, ItemBudget budget, int depth) throws java.io.IOException {
        if (depth > MAX_AVRO_DEPTH) {
            throw new AvroConformance("nesting exceeds " + MAX_AVRO_DEPTH + " levels");
        }
        switch (schema.getType()) {
            case NULL -> {
            }
            case BOOLEAN -> decoder.readBoolean();
            case INT -> decoder.readInt();
            case LONG -> decoder.readLong();
            case FLOAT -> decoder.readFloat();
            case DOUBLE -> decoder.readDouble();
            case STRING, BYTES -> skipSized(decoder);
            case FIXED -> decoder.skipFixed(schema.getFixedSize());
            case ENUM -> {
                int ordinal = decoder.readInt();
                if (ordinal < 0 || ordinal >= schema.getEnumSymbols().size()) {
                    throw new AvroConformance("enum " + schema.getFullName() + " ordinal " + ordinal
                            + " out of range (" + schema.getEnumSymbols().size() + " symbols)");
                }
            }
            case UNION -> {
                int index = decoder.readIndex();
                if (index < 0 || index >= schema.getTypes().size()) {
                    throw new AvroConformance("union index " + index + " out of range (" + schema.getTypes().size() + " branches)");
                }
                walkAvro(schema.getTypes().get(index), decoder, budget, depth + 1);
            }
            case RECORD -> {
                for (Schema.Field field : schema.getFields()) {
                    walkAvro(field.schema(), decoder, budget, depth + 1);
                }
            }
            case ARRAY -> {
                Schema item = schema.getElementType();
                long count = decoder.readArrayStart();
                while (count != 0) {
                    budget.consume(count, "an array");
                    for (long i = 0; i < count; i++) {
                        walkAvro(item, decoder, budget, depth + 1);
                    }
                    count = decoder.arrayNext();
                }
            }
            case MAP -> {
                Schema value = schema.getValueType();
                long count = decoder.readMapStart();
                while (count != 0) {
                    budget.consume(count, "a map");
                    for (long i = 0; i < count; i++) {
                        skipSized(decoder); // the key
                        walkAvro(value, decoder, budget, depth + 1);
                    }
                    count = decoder.mapNext();
                }
            }
        }
    }

    private static void skipSized(BinaryDecoder decoder) throws java.io.IOException {
        long length = decoder.readLong();
        if (length < 0) {
            throw new AvroConformance("negative string/bytes length " + length);
        }
        if (length > Integer.MAX_VALUE) {
            throw new AvroConformance("string/bytes length too large: " + length);
        }
        decoder.skipFixed((int) length);
    }

}
