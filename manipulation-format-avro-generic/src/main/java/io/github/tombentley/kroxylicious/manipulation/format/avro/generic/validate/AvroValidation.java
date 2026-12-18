/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic.validate;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

/**
 * Avro decode-validation helpers — transitional. The Avro format plan recasts the {@code AVRO} compiler's
 * artifact as a {@code PayloadParser<Object>} whose {@code parse} performs this walk internally (bounded by
 * the item budget and a max nesting depth); this class exists so the record-scope enforcer's Avro path keeps
 * applying the same rules while that lands. It is deleted when the enforcer is.
 *
 * <ul>
 *   <li>walk the schema with an allocation-free decoder: the payload must decode to exhaustion, or the
 *       trailing bytes are a conformance failure; a payload may not declare more than <em>maxItems</em>
 *       array/map elements in total (a {@code null}-element array encodes in 2 bytes per block count but
 *       pre-sizes an array in a naive reader — the bound here is what keeps a 5-byte payload from allocating
 *       gigabytes);</li>
 *   <li>an entry with no {@code avro-generic} flavor (an unknown raw type, or a flavor that failed to
 *       compile at fetch time) is a content failure, not a conformance failure (retrying with the same
 *       input will not help).</li>
 * </ul>
 *
 * <p>Both styles are offered, deliberately — callers pick:</p>
 * <ul>
 *   <li>{@link #validateAvro} returns the list of problems; empty means the payload conforms. Entries with
 *       no Avro artifact still throw — those are usage/content failures, not conformance outcomes;</li>
 *   <li>{@link #requireAvroConforms} does the same check and throws {@link RegistryContentException}
 *       (permanent) when anything is wrong.</li>
 * </ul>
 */
public final class AvroValidation {

    /**
     * The default bound on the total number of array/map elements a payload may declare, across all blocks of
     * all arrays and maps in one record. {@code null}-element (zero-byte) blocks would otherwise let a handful
     * of bytes declare unbounded repetitions. Set to {@code 0} on {@link #validateAvro(SchemaEntry, ByteBuffer, long)}
     * to disable the bound (e.g. for benchmarking; the decode itself allocates nothing regardless).
     */
    public static final long DEFAULT_MAX_AVRO_ITEMS = 1_000_000;

    private static final int MAX_AVRO_DEPTH = 1024;

    private AvroValidation() {
    }

    /**
     * Decode-validates a payload against the entry's Avro schema, bounded by {@link #DEFAULT_MAX_AVRO_ITEMS}.
     * The decode materializes nothing — values are walked and discarded, so no allocation is proportional to
     * the declared (untrusted) repetition counts; ordering of fields is all that matters.
     *
     * @param entry the compiled schema (never null); must carry an {@code avro-generic} artifact
     * @param payload the serialized payload, positioned anywhere (never null)
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws RegistryContentException if {@code entry} carries no {@code avro-generic} flavor (fail closed)
     */
    public static List<String> validateAvro(SchemaEntry entry, ByteBuffer payload) {
        return validateAvro(entry, payload, DEFAULT_MAX_AVRO_ITEMS);
    }

    /**
     * Decode-validates a payload against the entry's Avro schema. The decode materializes nothing; a payload
     * declaring more than {@code maxItems} array/map elements in total fails the check.
     *
     * @param entry the compiled schema (never null); must carry an {@code avro-generic} artifact
     * @param payload the serialized payload, positioned anywhere (never null)
     * @param maxItems the bound on total array/map elements across all blocks; zero or negative means no bound
     * @return the conformance problems; empty when the payload conforms
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     * @throws RegistryContentException if {@code entry} carries no {@code avro-generic} flavor (fail closed)
     */
    public static List<String> validateAvro(SchemaEntry entry, ByteBuffer payload, long maxItems) {
        Schema schema = requireArtifact(entry);
        Objects.requireNonNull(payload, "payload must not be null");
        byte[] bytes = toBytes(payload);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        ItemBudget budget = new ItemBudget(maxItems);
        try {
            walkAvro(schema, decoder, budget, 0);
        }
        catch (RuntimeException | IOException e) {
            return List.of("does not conform to AVRO schema " + entry.schemaId().describe() + ": " + rootMessage(e));
        }
        int trailing = decoder.remainingBytes();
        if (trailing > 0) {
            return List.of("does not conform to AVRO schema " + entry.schemaId().describe()
                    + ": " + trailing + " trailing byte(s) after the value");
        }
        return List.of();
    }

    /**
     * {@link #validateAvro(SchemaEntry, ByteBuffer)}, throwing on any problem.
     *
     * @param entry the compiled schema (never null); must carry an {@code avro-generic} artifact
     * @param payload the serialized payload (never null)
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no {@code avro-generic} flavor
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     */
    public static void requireAvroConforms(SchemaEntry entry, ByteBuffer payload) {
        throwIfErrors(validateAvro(entry, payload));
    }

    /**
     * {@link #validateAvro(SchemaEntry, ByteBuffer, long)}, throwing on any problem.
     *
     * @param entry the compiled schema (never null); must carry an {@code avro-generic} artifact
     * @param payload the serialized payload (never null)
     * @param maxItems the bound on total array/map elements; zero or negative means no bound
     * @throws RegistryContentException if the payload does not conform, or {@code entry} carries no {@code avro-generic} flavor
     * @throws NullPointerException if {@code entry} or {@code payload} is null
     */
    public static void requireAvroConforms(SchemaEntry entry, ByteBuffer payload, long maxItems) {
        throwIfErrors(validateAvro(entry, payload, maxItems));
    }

    private static Schema requireArtifact(SchemaEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        return entry.compiledAs(Schema.class, TreeType.AvroGeneric.INSTANCE);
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
