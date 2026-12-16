/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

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
 *   <li>payloads must be UTF-8 — see {@code JsonCodec#read}.</li>
 * </ul>
 *
 * <p>Proxy Users can override any of these (and the rest of the relevant Jackson features) with two maps, keyed by
 * the Jackson enum constant names: {@code readFeatures} names a {@code JsonReadFeature} (e.g.
 * {@code ALLOW_JAVA_COMMENTS}); {@code deserializationFeatures} names a {@code DeserializationFeature} (e.g.
 * {@code FAIL_ON_READING_DUP_TREE_KEY: false} to cope with a peer that emits duplicate keys). An unknown name
 * fails startup with a message naming the valid ones. Unknown names are the only validation; values are applied
 * verbatim, including to features whose defaults are strict.</p>
 */
final class FeatureConfigurations {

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
        JsonMapper.Builder builder = JsonMapper.builder()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        asJacksonFeatureMap(readFeatures, JsonReadFeature.class, "readFeatures").forEach(builder::configure);
        asConfigFeatureMap(deserializationFeatures, DeserializationFeature.class, "deserializationFeatures").forEach(builder::configure);
        return builder.build();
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
