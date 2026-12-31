/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code AvroDomainValidation} plugin.
 * @param treeType optional tree-type token pinning the AVRO flavor to check against (matched
 *        case-insensitively against the flavors the member's entry carries, e.g. {@code avro-generic});
 *        absent: the member's entry must carry exactly one flavor — more than one fails the member
 *        permanently naming the candidates (pin to one, or load one compiler per raw type). An unknown
 *        token fails the first member, at record time, naming the token and the flavors the entry carries
 * @param validations the entries (required, at least one); see the class Javadoc for the entry shape
 */
@edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored validations list is a defensive unmodifiable copy made in the compact constructor")
public record AvroDomainValidationConfig(@JsonProperty @Nullable String treeType,
                                         @JsonProperty @Nullable List<Validation> validations) {

    /** Normalises and validates the members at binding time. */
    public AvroDomainValidationConfig {
        if (treeType != null) {
            treeType = treeType.trim().toLowerCase(java.util.Locale.ROOT);
            if (treeType.isEmpty()) {
                throw new PluginConfigurationException(
                        "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
            }
        }
        if (validations != null) {
            for (int i = 0; i < validations.size(); i++) {
                if (validations.get(i) == null) {
                    throw new PluginConfigurationException("validations[" + i + "] must not be null");
                }
            }
            validations = List.copyOf(validations);
        }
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
    public record Validation(@JsonProperty @Nullable String path,
                             @JsonProperty @Nullable String code,
                             @JsonProperty @Nullable Long minMatches,
                             @JsonProperty @Nullable Long maxMatches,
                             @JsonProperty @Nullable List<SubCheck> checks) {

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
     * @param check the boolean CEL predicate (never blank; at most 4096 UTF-8 bytes); compiled at artifact
     *             build, once per candidate position-type signature the kind admits
     * @param message the static failure message (never blank)
     */
    public record SubCheck(@JsonProperty @Nullable JsonNode kind,
                           @JsonProperty @Nullable String check,
                           @JsonProperty @Nullable String message) {}
}
