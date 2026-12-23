/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A payload-scope step that stamps a header onto the record being processed — or strips its last occurrence —
 * and passes the member through unchanged. Used to prove that a payload-scope step nested behind {@code ApplyTo}
 * can edit the record's headers end to end. When {@code strip} is true the occurrence is removed regardless of
 * whether one was present (the caller does not inspect the result); otherwise {@code value} is appended under
 * {@code key} — a null {@code value} produces a null-valued header. Test scaffolding, never shipped.
 */
@Plugin(configType = HeaderStamp.Config.class)
public final class HeaderStamp implements PayloadTransformService<HeaderStamp.Config> {

    /**
     * Configuration for the plugin.
     * @param key the header name to stamp or strip (required, never empty)
     * @param value the header value to stamp; null or absent produces a null-valued header; ignored when stripping
     * @param strip remove the last occurrence instead of stamping (default false)
     */
    public record Config(@JsonProperty(required = true) String key,
                         @JsonProperty @Nullable String value,
                         @JsonProperty boolean strip) {

        /**
         * Creates the configuration.
         */
        public Config {
            Objects.requireNonNull(key, "key must not be null");
            if (key.isEmpty()) {
                throw new IllegalArgumentException("key must not be empty");
            }
        }
    }

    /**
     * Creates the plugin.
     */
    public HeaderStamp() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        byte[] bytes = config.value() == null ? null : config.value().getBytes(StandardCharsets.UTF_8);
        return (member, context1) -> {
            if (config.strip()) {
                context1.removeLastHeader(config.key());
            }
            else {
                context1.appendHeader(config.key(), bytes == null ? null : bytes.clone());
            }
            return CompletableFuture.completedFuture(Result.value(member));
        };
    }
}
