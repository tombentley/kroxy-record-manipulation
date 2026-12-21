/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.ConfigFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the {@link ObjectMapper} used to parse (and re-emit) JSON payloads, with strict defaults and optional
 * Proxy User overrides. The strict defaults:
 *
 * <ul>
 *   <li>{@code FAIL_ON_TRAILING_TOKENS} — a document with trailing content after the root value is rejected,
 *       not silently truncated;</li>
 *   <li>{@code FAIL_ON_READING_DUP_TREE_KEY} — an object carrying a duplicate key is rejected; last-writer-wins
 *       would hide a validation bypass for downstream first-wins parsers;</li>
 *   <li>{@code USE_BIG_DECIMAL_FOR_FLOATS} — floating-point numbers are read as {@link java.math.BigDecimal},
 *       so editing one field does not re-serialize unrelated numbers out of their exact decimal form;</li>
 *   <li>payloads must be UTF-8 — see {@link #decodeUtf8}.</li>
 * </ul>
 *
 * <p>Every mapper built here sits on one shared {@link JsonFactory} whose {@link StreamReadConstraints} are
 * pinned — {@value #MAX_NESTING_DEPTH} nesting levels, {@value #MAX_DOCUMENT_LENGTH} document bytes,
 * {@value #MAX_STRING_LENGTH} characters per string, {@value #MAX_NUMBER_LENGTH} characters per number,
 * {@value #MAX_NAME_LENGTH} characters per property name — so payloads that would make the parser allocate or
 * recurse out of proportion to their size are rejected before they are materialised. The constraints are fixed,
 * not Proxy User-configurable (that is issue #20's decision to make, deliberately per scope).</p>
 *
 * <p>Proxy Users can override the Jackson features (and the rest of the relevant Jackson features) with two maps,
 * keyed by the Jackson enum constant names: {@code readFeatures} names a {@code JsonReadFeature} (e.g.
 * {@code ALLOW_JAVA_COMMENTS}); {@code deserializationFeatures} names a {@code DeserializationFeature} (e.g.
 * {@code FAIL_ON_READING_DUP_TREE_KEY: false} to cope with a peer that emits duplicate keys). An unknown name
 * fails startup with a message naming the valid ones. Unknown names are the only validation; values are applied
 * verbatim, including to features whose defaults are strict. Feature overrides never relax the
 * {@link StreamReadConstraints} — those have no feature switch.</p>
 */
final class FeatureConfigurations {

    /**
     * Maximum nesting depth of a JSON document (arrays and objects). Payload-bound: one frame of a Kafka
     * record never legitimately nests past a handful of levels; 256 is far above real payloads and far below
     * what would let a hostile document exhaust the stack.
     */
    static final int MAX_NESTING_DEPTH = 256;

    /**
     * Maximum document length in bytes. A hard ceiling on the byte[] the parse paths build from the payload;
     * the proxy's frame caps bound records first, this bounds the mapper itself. 8 MiB is far above any
     * sane Kafka JSON record.
     */
    static final long MAX_DOCUMENT_LENGTH = 8L * 1024 * 1024;

    /**
     * Maximum characters per JSON string literal.
     */
    static final int MAX_STRING_LENGTH = 1_000_000;

    /**
     * Maximum characters per JSON number literal.
     */
    static final int MAX_NUMBER_LENGTH = 1_000;

    /**
     * Maximum characters per JSON property name.
     */
    static final int MAX_NAME_LENGTH = 50_000;

    /**
     * The one strict factory — pinned {@link StreamReadConstraints}, shared by every mapper built in this
     * module (the codec's and the schema parser's), so the two can never drift apart on the wire-level rules.
     * Instances created with overrides own a private mapper but share this factory.
     */
    private static final JsonFactory STRICT_FACTORY = JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder()
                    .maxNestingDepth(MAX_NESTING_DEPTH)
                    .maxDocumentLength(MAX_DOCUMENT_LENGTH)
                    .maxStringLength(MAX_STRING_LENGTH)
                    .maxNumberLength(MAX_NUMBER_LENGTH)
                    .maxNameLength(MAX_NAME_LENGTH)
                    .build())
            .build();

    /**
     * The shared strict mapper — one instance, handed out for the no-overrides case, used by the codec's
     * default constructor and by the schema parser artifact ({@code JsonSchemaParser}), so the two can never
     * drift apart on the parse rules. Instances created with overrides get their own private mapper.
     */
    private static final ObjectMapper STRICT_SHARED = buildStrictMapper(null, null);

    private FeatureConfigurations() {
    }

    /**
     * Builds a strict {@link ObjectMapper}, applying any Proxy User overrides.
     * @param readFeatures {@code JsonReadFeature} overrides by enum-constant name, or null
     * @param deserializationFeatures {@code DeserializationFeature} overrides by enum-constant name, or null
     * @throws IllegalArgumentException if a key is not a known feature name
     */
    static ObjectMapper strictMapper(@Nullable Map<String, Boolean> readFeatures,
                                     @Nullable Map<String, Boolean> deserializationFeatures) {
        if (readFeatures == null && deserializationFeatures == null) {
            return STRICT_SHARED;
        }
        return buildStrictMapper(readFeatures, deserializationFeatures);
    }

    private static ObjectMapper buildStrictMapper(@Nullable Map<String, Boolean> readFeatures,
                                                  @Nullable Map<String, Boolean> deserializationFeatures) {
        JsonMapper.Builder builder = JsonMapper.builder(STRICT_FACTORY)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        asJacksonFeatureMap(readFeatures, JsonReadFeature.class, "readFeatures").forEach(builder::configure);
        asConfigFeatureMap(deserializationFeatures, DeserializationFeature.class, "deserializationFeatures").forEach(builder::configure);
        return builder.build();
    }

    /**
     * Strictly decodes UTF-8, tolerating a single leading BOM. Anything else — invalid byte sequences, or any
     * other encoding — fails the payload. Throws {@link IllegalArgumentException} with a static description
     * (never any decoder text) when the bytes are not strict UTF-8.
     */
    static String decodeUtf8(byte[] bytes) {
        int offset = bytes.length >= 3 && bytes[0] == (byte) 0xEF && bytes[1] == (byte) 0xBB && bytes[2] == (byte) 0xBF ? 3 : 0;
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, offset, bytes.length - offset))
                    .toString();
        }
        catch (CharacterCodingException e) {
            throw new IllegalArgumentException("not valid UTF-8", e);
        }
    }

    private static <E extends Enum<E> & com.fasterxml.jackson.core.util.JacksonFeature> Map<E, Boolean> asJacksonFeatureMap(
                                                                                                                            @Nullable Map<String, Boolean> map,
                                                                                                                            Class<E> enumClass, String parameter) {
        return asFeatureMap(map, enumClass, parameter);
    }

    private static <E extends Enum<E> & ConfigFeature> Map<E, Boolean> asConfigFeatureMap(@Nullable Map<String, Boolean> map,
                                                                                          Class<E> enumClass, String parameter) {
        return asFeatureMap(map, enumClass, parameter);
    }

    private static <E extends Enum<E>> Map<E, Boolean> asFeatureMap(@Nullable Map<String, Boolean> map, Class<E> enumClass,
                                                                    String parameter) {
        if (map == null) {
            return Map.of();
        }
        var result = new HashMap<E, Boolean>();
        for (Map.Entry<String, Boolean> entry : map.entrySet()) {
            String name = entry.getKey();
            try {
                result.put(Enum.valueOf(enumClass, name), entry.getValue());
            }
            catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("unknown " + parameter + " key '" + name + "'; valid keys are "
                        + Arrays.stream(enumClass.getEnumConstants()).map(Enum::name).collect(Collectors.joining(", ")));
            }
        }
        return result;
    }
}
