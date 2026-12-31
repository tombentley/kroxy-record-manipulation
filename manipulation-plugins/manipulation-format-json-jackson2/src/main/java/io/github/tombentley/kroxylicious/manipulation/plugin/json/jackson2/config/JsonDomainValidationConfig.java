/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

/**
 * Configuration for the {@code JsonDomainValidation} plugin — the bound shape of its YAML configuration as a
 * tree of records. Nested sub-structures of the bound shape live here, nested inside the owning record.
 * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec
 *        used for unframed {@code Payload.Bytes} members; a resolved member's tree is validated as carried,
 *        never re-parsed, so the maps do not apply to it
 * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec
 * @param validations the entries (required, at least one); see the class Javadoc for the entry shape
 */
@edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored lists are defensive unmodifiable copies made in the compact constructor")
public record JsonDomainValidationConfig(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures,
                                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<Validation> validations) {

    /** Normalises and validates the members at binding time. */
    public JsonDomainValidationConfig {
        if (validations != null) {
            for (int i = 0; i < validations.size(); i++) {
                if (validations.get(i) == null) {
                    throw new PluginConfigurationException("validations[" + i + "] must not be null");
                }
            }
            validations = List.copyOf(validations);
        }
        readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
        deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
    }

    /**
     * One configured validation entry: a path, optional machine code, an explicit match cardinality and the
     * sub-checks. {@code minMatches} is required — an entry without it fails configuration.
     * @param path the selector (the path-selection Tier-0 grammar; compiled at startup)
     * @param code optional machine token for logs/recordErrors (never a metrics label); defaults to
     *             {@code domain-validation}
     * @param minMatches the required minimum match count ({@code >= 0}; {@code 0} = when-present,
     *             {@code 1} = required) — required, no default
     * @param maxMatches the optional maximum match count ({@code null} = unbounded; otherwise {@code >= minMatches})
     * @param checks the sub-checks, at least one (see the class Javadoc)
     */
    public record Validation(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String path,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String code,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long minMatches,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long maxMatches,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<SubCheck> checks) {

        /** Rejects null entries in the checks list at binding time. */
        public Validation {
            if (checks != null) {
                for (int i = 0; i < checks.size(); i++) {
                    if (checks.get(i) == null) {
                        throw new PluginConfigurationException("checks[" + i + "] must not be null");
                    }
                }
                checks = List.copyOf(checks);
            }
        }
    }

    /**
     * One sub-check of an entry: the position kinds it admits, the boolean CEL predicate, and the static
     * operator-facing message a failure reports — verbatim in every problem this sub-check produces.
     * @param kind the kinds, as a scalar token ({@code kind: string}) or a list of tokens
     *             ({@code kind: [int, uint]}); required, no default; tokens outside the closed CEL-name set are
     *             rejected at startup
     * @param check the boolean CEL predicate (never blank; at most 4096 UTF-8 bytes); compiled at startup
     *             against an untyped environment ({@code value} and {@code this} as {@code dyn})
     * @param message the static failure message (never blank)
     */
    public record SubCheck(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable JsonNode kind,
                           @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String check,
                           @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String message) {}
}
