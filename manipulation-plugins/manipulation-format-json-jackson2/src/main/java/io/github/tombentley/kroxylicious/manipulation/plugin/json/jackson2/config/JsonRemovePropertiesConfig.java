/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

/**
 * Configuration for the {@code JsonRemoveProperties} plugin. The stored list is a defensive unmodifiable copy made in the compact
 * constructor, so returning it exposes no mutable state.
 * @param remove the JSONPaths of the properties to remove (required, at least one entry, each starting with '$')
 * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec's mapper
 * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec's mapper
 */
@edu.umd.cs.findbugs.annotations.SuppressFBWarnings("EI_EXPOSE_REP")
public record JsonRemovePropertiesConfig(@JsonProperty("remove") List<String> remove,
                                         @JsonProperty("readFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                                         @JsonProperty("deserializationFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures) {
    /** Defensive copy, so neither the caller's list nor the stored one can be mutated afterwards; null entries are rejected here. */
    public JsonRemovePropertiesConfig {
        if (remove != null) {
            for (String entry : remove) {
                if (entry == null) {
                    throw new PluginConfigurationException("remove entries must not be null");
                }
            }
            remove = List.copyOf(remove);
        }
        readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
        deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
    }

    /** Convenience constructor for the common case: no mapper overrides. */
    public JsonRemovePropertiesConfig(List<String> remove) {
        this(remove, null, null);
    }
}
