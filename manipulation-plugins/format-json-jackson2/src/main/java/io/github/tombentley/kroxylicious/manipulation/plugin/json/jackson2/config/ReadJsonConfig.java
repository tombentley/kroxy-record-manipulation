/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code ReadJson} plugin.
 * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied on top of
 *        the strict defaults — e.g. {@code ALLOW_JAVA_COMMENTS: true} to cope with a peer that emits comments
 * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name —
 *        e.g. {@code FAIL_ON_READING_DUP_TREE_KEY: false} to cope with a peer that emits duplicate keys
 */
public record ReadJsonConfig(@JsonProperty @Nullable Map<String, Boolean> readFeatures,
                             @JsonProperty @Nullable Map<String, Boolean> deserializationFeatures) {

    public ReadJsonConfig {
        // snapshot and reject null keys/values at binding time, as the codec's callers do
        readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
        deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
    }
}
