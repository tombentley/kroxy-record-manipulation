/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code JsonRedaction} plugin — the bound shape of its YAML configuration as a record.
 * @param masks the entries (required, at least one); see the plugin class Javadoc for the entry shape
 */
@edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored masks list is a defensive unmodifiable copy made in the compact constructor")
public record JsonRedactionConfig(@JsonProperty @Nullable List<Mask> masks) {

    /** Normalises and validates the members at binding time. */
    public JsonRedactionConfig {
        if (masks != null) {
            for (int i = 0; i < masks.size(); i++) {
                if (masks.get(i) == null) {
                    throw new PluginConfigurationException("masks[" + i + "] must not be null");
                }
            }
            masks = List.copyOf(masks);
        }
    }

    /**
     * One configured mask entry: a path and the replacement. {@code with} is required; an explicit YAML
     * {@code null} is a present literal replacing with JSON null (position becomes JSON null) — it is not an
     * absent key. Unknown keys fail binding.
     * @param path the selector (the path-selection Tier-0 grammar; compiled at startup)
     * @param with the replacement as a YAML literal, bound as a Jackson {@code JsonNode} and spliced verbatim
     *        into every matched position — any JSON value, including {@code null}. No coercion is applied:
     *        JSON has no position typing, so there is nothing to coerce against
     */
    public record Mask(@JsonProperty @Nullable String path,
                       @JsonProperty("with") @Nullable JsonNode with) {}
}
