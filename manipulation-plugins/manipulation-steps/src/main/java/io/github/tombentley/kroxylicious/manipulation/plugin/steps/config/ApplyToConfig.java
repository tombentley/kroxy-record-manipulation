/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code ApplyTo} bridge step.
 *
 * @param recordMember the record member to apply the payload-scope step to: {@code recordKey}, {@code recordValue}
 *           or {@code headersWithKey(<name>)} — {@code <name>} is an exact, case-sensitive header name (never null)
 * @param via the payload-scope step to apply (never null); its configuration is understood only by that plugin
 */
public record ApplyToConfig(@JsonProperty(required = true) RecordMemberTarget recordMember,
                            @JsonProperty(required = true) Via via) {

    /**
     * Applies the defaults and validates the members.
     */
    public ApplyToConfig {
        Objects.requireNonNull(recordMember, "recordMember must not be null");
        Objects.requireNonNull(via, "via must not be null");
    }

    /**
     * The nested payload-scope step to apply to the targeted member. Payload-scope plugins are never addressed
     * directly from a manipulation's {@code steps}; they are nested here, one level deep, and no further. To
     * apply an ordered sequence of payload-scope steps, name the {@code Chain} plugin — it composes its configured
     * sequence on the member and counts as one nested step; a chain cannot nest a chain.
     *
     * @param plugin the payload-scope plugin implementation name (never null nor empty); resolved at startup
     * @param config the payload-scope plugin's own configuration; bound at configuration-parse time against
     *               that plugin's config type. May be absent: absent means the plugin is configured with a null
     *               configuration, which a plugin that takes no configuration accepts
     */
    public record Via(@JsonProperty(required = true) @PluginImplName(PayloadTransformService.class) String plugin,
                      @PluginImplConfig(implNameProperty = "plugin") @Nullable Object config) {

        /**
         * Creates a via reference.
         * @param plugin the plugin name (never null nor empty)
         * @param config the plugin's configuration, or null
         * @throws NullPointerException if {@code plugin} is null
         * @throws IllegalArgumentException if {@code plugin} is empty
         */
        public Via {
            Objects.requireNonNull(plugin, "via.plugin must not be null");
            if (plugin.isEmpty()) {
                throw new IllegalArgumentException("via.plugin must not be empty");
            }
        }
    }
}
