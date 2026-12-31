/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame.config;

import java.util.Locale;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

/**
 * Configuration for the {@code Reframe} step.
 * @param targetId the target schema id (a JSON number; must fit a signed 32-bit int — see the class
 *        javadoc for why the binding is not narrowed); absent = keep the carried id
 * @param encoding the target encoding — {@code binary} or {@code json} for AVRO, {@code strict} for JSON
 *        Schema; absent = keep the carried encoding
 * @param targetService the name of the {@code SchemaRegistryClientFactory} named service the target id
 *        lives in; absent = no registry I/O — the carried entry rides on under the new id
 */
public record ReframeConfig(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long targetId,
                            @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String encoding,
                            @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String targetService) {

    /** Normalises and validates the members at binding time. */
    public ReframeConfig {
        if (targetService != null) {
            targetService = targetService.trim();
            if (targetService.isEmpty()) {
                throw new PluginConfigurationException("targetService must not be blank");
            }
        }
        if (targetId != null && targetId < 0) {
            throw new PluginConfigurationException("targetId must not be negative; was " + targetId);
        }
        // beyond non-negativity the binding stays wide — the signed-32 range is enforced at record time,
        // against the member's framing, so a wider id type can land without a configuration-surface change
        encoding = encodingToken(encoding);
    }

    /**
    * Normalises and validates an {@code encoding:} token.
    * @param encoding the configured token, or null
    * @return the normalised token, or null when {@code encoding} was null
    * @throws PluginConfigurationException for a blank token or a token outside the supported set
    */
    private static @edu.umd.cs.findbugs.annotations.Nullable String encodingToken(@edu.umd.cs.findbugs.annotations.Nullable String encoding) {
        if (encoding == null) {
            return null;
        }
        String token = encoding.trim().toLowerCase(Locale.ROOT);
        if (token.isEmpty()) {
            throw new PluginConfigurationException(
                    "encoding must not be blank; expected binary, json (Avro) or strict (JSON)");
        }
        if (!"binary".equals(token) && !"json".equals(token) && !"strict".equals(token)) {
            throw new PluginConfigurationException(
                    "encoding '" + encoding
                            + "' is not supported; expected binary or json (Avro) or strict (JSON Schema)");
        }
        return token;
    }
}
