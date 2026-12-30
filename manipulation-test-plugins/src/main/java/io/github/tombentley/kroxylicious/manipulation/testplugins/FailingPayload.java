/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;

/**
 * A payload-scope step that always throws {@link IllegalStateException} with the configured message. Used to
 * prove that a failure raised by a nested payload-scope plugin fails the enclosing record, with attribution to
 * the step that invoked it.
 */
@Plugin(configType = FailingPayload.Config.class)
public final class FailingPayload implements PayloadTransformService<FailingPayload.Config> {

    /**
     * Configuration for the plugin.
     * @param message the exception message (never null)
     */
    public record Config(@JsonProperty(required = true) String message) {

        /**
         * Creates the configuration.
         * @param message the exception message (never null)
         * @throws NullPointerException if {@code message} is null
         */
        public Config {
            Objects.requireNonNull(message, "message must not be null");
        }
    }

    /**
     * Creates the plugin.
     */
    public FailingPayload() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        String message = config.message();
        return (member, context1) -> {
            throw new IllegalStateException(message);
        };
    }
}
