/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code SchemaValidation} step.
 * @param treeType optional tree-type token pinning the flavor members are validated against (matched
 *        case-insensitively against the flavors a member's entry carries, e.g. {@code avro-generic},
 *        {@code jackson2}); see the plugin's javadoc for the selection rules and failure modes
 */
public record SchemaValidationConfig(@JsonProperty @Nullable String treeType) {

    /** Normalises and validates the members at binding time. */
    public SchemaValidationConfig {
        treeType = normaliseTreeType(treeType);
    }

    private static @edu.umd.cs.findbugs.annotations.Nullable String normaliseTreeType(
                                                                                      @edu.umd.cs.findbugs.annotations.Nullable String treeType) {
        if (treeType == null) {
            return null;
        }
        String token = treeType.trim().toLowerCase(java.util.Locale.ROOT);
        if (token.isEmpty()) {
            throw new PluginConfigurationException(
                    "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
        }
        return token;
    }
}
