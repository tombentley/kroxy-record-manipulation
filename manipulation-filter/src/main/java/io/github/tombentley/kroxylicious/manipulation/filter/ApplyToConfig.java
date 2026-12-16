/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.Locale;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonValue;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code ApplyTo} bridge step.
 *
 * @param recordMember the record member to apply the payload-scope step to: {@code recordKey}, {@code recordValue}
 *           or {@code headersWithKey(<name>)} — {@code <name>} is an exact, case-sensitive header name (never null)
 * @param onAbsentMember what to do when the targeted member is absent: {@code skip} (keep, the default),
 *               {@code fail} (fail the record) or {@code clear} (no-op edit; the member is already absent)
 * @param via the payload-scope step to apply (never null); its configuration is understood only by that plugin
 */
public record ApplyToConfig(@JsonProperty(required = true) RecordMemberTarget recordMember,
                            @Nullable Absent onAbsentMember,
                            @JsonProperty(required = true) Via via) {

    /**
     * Applies the defaults and validates the members.
     */
    public ApplyToConfig {
        Objects.requireNonNull(recordMember, "recordMember must not be null");
        onAbsentMember = onAbsentMember != null ? onAbsentMember : Absent.SKIP;
        Objects.requireNonNull(via, "via must not be null");
    }

    /**
     * What the bridge does when the targeted record member is absent.
     */
    public enum Absent {

        /** Keep the record unchanged (the default). */
        SKIP,
        /** Fail the record. The failure is attributed to the step. */
        FAIL,
        /** Ensure the member is cleared: an absent key or value stays absent (a no-op edit); all headers with the targeted name — including any with null values — are removed. */
        CLEAR;

        private final String wire = name().toLowerCase(Locale.ROOT);

        /**
         * {@return the lowercase configuration spelling of this policy}
         */
        @JsonValue
        public String wire() {
            return wire;
        }

        /**
         * Parses an onAbsentMember policy from its configuration spelling, case-insensitively.
         * @param wire the configured value (never null)
         * @return the policy
         * @throws IllegalArgumentException if the value names no known policy
         */
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Absent fromWire(String wire) {
            if (wire != null) {
                for (Absent absent : values()) {
                    if (absent.wire.equalsIgnoreCase(wire)) {
                        return absent;
                    }
                }
            }
            throw new IllegalArgumentException(
                    "Unknown onAbsentMember policy '" + wire + "'; expected one of skip, fail, clear");
        }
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
