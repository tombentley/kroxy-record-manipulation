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

import io.github.tombentley.kroxylicious.manipulation.payload.PayloadTransformService;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code ApplyTo} bridge step.
 *
 * @param to the record member to apply the payload-scope step to: {@code key}, {@code value} or
 *           {@code header(<name>)} — {@code <name>} is an exact, case-sensitive header name (never null)
 * @param onAbsentMember what to do when the targeted member is absent: {@code skip} (keep, the default),
 *               {@code fail} (fail the record) or {@code clear} (no-op edit; the member is already absent)
 * @param via the payload-scope step to apply (never null); its configuration is understood only by that plugin
 */
public record ApplyToConfig(@JsonProperty(required = true) Target to,
                            @Nullable Absent onAbsentMember,
                            @JsonProperty(required = true) Via via) {

    /**
     * Applies the defaults and validates the members.
     */
    public ApplyToConfig {
        Objects.requireNonNull(to, "to must not be null");
        onAbsentMember = onAbsentMember != null ? onAbsentMember : Absent.SKIP;
        Objects.requireNonNull(via, "via must not be null");
    }

    /**
     * The record member a payload-scope step applies to. Spelled in configuration as {@code key}, {@code value}
     * or {@code header(<name>)}; anything else is rejected at bind time.
     */
    public static final class Target {

        /**
         * Which member the bridge targets.
         */
        public enum Kind {

            /** The record's key. */
            KEY,
            /** The record's value. */
            VALUE,
            /** Every header with the configured exact name. */
            HEADER
        }

        private static final Target KEY = new Target(Kind.KEY, null);
        private static final Target VALUE = new Target(Kind.VALUE, null);

        private final Kind kind;
        @Nullable
        private final String headerName;

        private Target(Kind kind, @Nullable String headerName) {
            this.kind = kind;
            this.headerName = headerName;
        }

        /**
         * Parses a target spelling. The header form requires exactly one pair of parentheses with a non-empty,
         * parenthesis-free name between them; the name is matched exactly, never as a pattern.
         * @param value the configuration spelling (never null)
         * @return the parsed target
         * @throws IllegalArgumentException if {@code value} is not {@code key}, {@code value} or {@code header(<name>)}
         */
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Target parse(String value) {
            Objects.requireNonNull(value, "to must not be null");
            return switch (value) {
                case "key" -> KEY;
                case "value" -> VALUE;
                default -> {
                    if (value.startsWith("header(") && value.endsWith(")")) {
                        String name = value.substring("header(".length(), value.length() - 1);
                        if (name.isEmpty()) {
                            throw new IllegalArgumentException("ApplyTo 'to': the header name must not be empty: " + value);
                        }
                        if (name.indexOf('(') >= 0 || name.indexOf(')') >= 0) {
                            throw new IllegalArgumentException("ApplyTo 'to': the header name must not contain parentheses: " + value);
                        }
                        yield new Target(Kind.HEADER, name);
                    }
                    throw new IllegalArgumentException(
                            "ApplyTo 'to' must be one of 'key', 'value' or 'header(<name>)' but was: '" + value + "'");
                }
            };
        }

        /**
         * The configuration spelling of this target (the inverse of {@link #parse(String)}).
         * @return the spelling
         */
        @JsonValue
        public String toConfig() {
            return kind == Kind.HEADER ? "header(" + headerName + ")" : kind.name().toLowerCase(Locale.ROOT);
        }

        /**
         * {@return which member this target names}
         */
        public Kind kind() {
            return kind;
        }

        /**
         * The header name this target names, when {@link #kind()} is {@link Kind#HEADER}; otherwise null.
         * @return the header name, or null
         */
        @Nullable
        public String headerName() {
            return headerName;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Target target)) {
                return false;
            }
            return kind == target.kind && Objects.equals(headerName, target.headerName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(kind, headerName);
        }

        @Override
        public String toString() {
            return toConfig();
        }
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
     * The nested payload-scope step to apply to the targeted member. L2 plugins are never addressed directly
     * from a manipulation's {@code steps}; they are nested here, one level deep, and no further.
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
