/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code Chain} step.
 * @param steps the payload-scope steps to apply, in order (at least one; required)
 */
public record ChainConfig(@JsonProperty(required = true) List<Step> steps) {

    /**
     * Applies the defaults and validates the members.
     */
    public ChainConfig {
        Objects.requireNonNull(steps, "steps must not be null; configure at least one step");
        steps = List.copyOf(steps);
        if (steps.isEmpty()) {
            throw new IllegalArgumentException("steps must contain at least one step");
        }
    }

    /**
     * One configured step of the chain. The nested payload-scope step is resolved and configured at startup,
     * once, before the proxy starts serving; its configuration is understood only by that plugin.
     * @param plugin the payload-scope plugin implementation name (required, never empty)
     * @param config the payload-scope plugin's own configuration; bound at configuration-parse time against
     *               that plugin's config type. May be absent: absent means the plugin is configured with a
     *               null configuration, which a plugin that takes no configuration accepts
     */
    public record Step(@JsonProperty(required = true) @PluginImplName(PayloadTransformService.class) String plugin,
                       @PluginImplConfig(implNameProperty = "plugin") @Nullable Object config) {

        /**
         * Applies defaults and validates the members.
         */
        public Step {
            Objects.requireNonNull(plugin, "steps[].plugin must not be null");
            if (plugin.isEmpty()) {
                throw new IllegalArgumentException("steps[].plugin must not be empty");
            }
        }
    }
}
