/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code WriteAvro} plugin.
 * @param encoding the wire encoding the re-tagged member is to carry — {@code binary} (the default) or
 *        {@code json}; a token naming what the bytes should become, not what the tree is
 */
public record WriteAvroConfig(@JsonProperty @Nullable String encoding) {

    /** Normalises and validates the member at binding time. */
    public WriteAvroConfig {
        encoding = normaliseEncoding(encoding);
    }

    private static @Nullable String normaliseEncoding(@Nullable String encoding) {
        if (encoding == null) {
            return null;
        }
        String token = encoding.trim().toLowerCase(java.util.Locale.ROOT);
        if (token.isEmpty()) {
            throw new PluginConfigurationException("encoding must not be blank; expected 'binary' or 'json'");
        }
        if (!"binary".equals(token) && !"json".equals(token)) {
            throw new PluginConfigurationException(
                    "encoding '" + encoding + "' is not supported; expected 'binary' or 'json'");
        }
        return token;
    }
}
