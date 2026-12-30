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
 * Configuration for the {@code ReadAvro} plugin.
 * @param encoding the wire encoding of the member — {@code binary} (the default) or {@code json}; names what
 *        the bytes are, not what they should become
 * @param avroMaxDecodedItems optional bound on the total number of array/map elements a binary payload may
 *        declare (default {@code 1000000}; {@code 0} disables the bound). Rejected when {@code encoding} is
 *        {@code json}, which has no declared-items bound. The walk itself allocates nothing; the bound is
 *        what stops a tiny payload declaring an unbounded number of zero-byte elements
 */
public record ReadAvroConfig(@JsonProperty @Nullable String encoding,
                             @JsonProperty @Nullable Integer avroMaxDecodedItems) {

    /** Normalises and validates the members at binding time. */
    public ReadAvroConfig {
        encoding = normaliseEncoding(encoding);
        if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
            throw new PluginConfigurationException(
                    "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
        }
        if (avroMaxDecodedItems != null && "json".equals(encoding)) {
            throw new PluginConfigurationException(
                    "avroMaxDecodedItems is only meaningful for encoding: binary — the JSON encoding has no "
                            + "declared-items bound for the limit to apply to");
        }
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
                    "encoding '" + encoding + "' is not supported; expected 'binary' or 'json' (for Avro JSON)");
        }
        return token;
    }
}
