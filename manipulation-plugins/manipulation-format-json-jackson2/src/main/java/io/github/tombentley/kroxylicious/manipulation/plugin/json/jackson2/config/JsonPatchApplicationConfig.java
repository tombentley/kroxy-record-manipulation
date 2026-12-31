/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * Configuration for the {@code JsonPatchApplication} plugin. The stored patch is a defensive deep copy made in the compact constructor, so
 * the tree the configuration was bound from can be mutated afterwards without affecting the plugin; null is
 * allowed here and rejected in {@code configure} with a legible message.
 * @param patch the RFC 6902 JSON Patch document, as a YAML list of operation objects (required)
 * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec's mapper
 * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec's mapper
 */
public record JsonPatchApplicationConfig(@JsonProperty("patch") JsonNode patch,
                                         @JsonProperty("readFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                                         @JsonProperty("deserializationFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures) {
    /** Defensive copy, so the patch is the plugin's own snapshot; null is rejected at configure time with a clear message. */
    public JsonPatchApplicationConfig {
        patch = patch == null ? null : patch.deepCopy();
        readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
        deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
    }

    /** Convenience constructor for the common case: no mapper overrides. */
    public JsonPatchApplicationConfig(JsonNode patch) {
        this(patch, null, null);
    }
}
