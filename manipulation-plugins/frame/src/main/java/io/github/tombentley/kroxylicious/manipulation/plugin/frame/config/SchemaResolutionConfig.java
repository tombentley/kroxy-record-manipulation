/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame.config;

import java.util.regex.Pattern;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.HeaderFraming;

/**
 * Configuration for the {@code SchemaResolution} step.
 * @param framing the framing family — {@code confluent} or {@code header}; required for the framed shape,
 *        forbidden together with {@code schema}
 * @param service the name of the {@code SchemaRegistryClientFactory} named service the frames resolve
 *        against — required for the framed shape, forbidden together with {@code schema}
 * @param idHeader the header carrying the schema id — required for {@code framing: header}, rejected for
 *        {@code framing: confluent} and for the configured shape
 * @param idBytes the identity width for {@code framing: header} — {@code 4} (default) or {@code 8}; rejected
 *        for {@code framing: confluent} and for the configured shape
 * @param schema the configured-schema shape — exactly one of {@code framing} or {@code schema} is required
 */
public record SchemaResolutionConfig(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String framing,
                                     @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                                     @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String idHeader,
                                     @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer idBytes,
                                     @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Schema schema) {

    /**
    * The configured-schema shape — a schema attached by configuration rather than read from a frame.
    * Exactly one source is required: {@code file} (+ {@code rawType} + {@code compiler}), or
    * {@code service} + {@code contentId}.
    * @param file the path of the schema document — read once at configure time (never at record time)
    * @param rawType the raw schema type token for the file's document (e.g. {@code AVRO}, {@code JSON});
    *        required for {@code file}, forbidden with {@code service}
    * @param compiler the plugin implementation name of the schema compiler for the document
    *        (e.g. {@code AvroSchemaCompiler}, {@code JsonSchemaCompiler}) — required for {@code file},
    *        forbidden with {@code service}
    * @param service the name of the {@code SchemaRegistryClientFactory} named service the reference resolves
    *        against — required with {@code contentId}, forbidden with {@code file}
    * @param contentId the registry content id to resolve — required with {@code service}, forbidden with
    *        {@code file}
    */
    private static final Pattern RAW_SCHEMA_TYPE = Pattern.compile("[A-Za-z0-9._-]+");

    public record Schema(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String file,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String rawType,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String compiler,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer contentId) {

        /** Normalises and validates the members at binding time. */
        public Schema {
            file = blankToNull(file, "file");
            rawType = normaliseRawType(rawType);
            compiler = blankToNull(compiler, "compiler");
            service = blankToNull(service, "schema.service");
            if (contentId != null && contentId < 0) {
                throw new PluginConfigurationException(
                        "contentId must not be negative; was " + contentId);
            }
            boolean fileSource = file != null;
            boolean refSource = service != null || contentId != null;
            if (fileSource && refSource) {
                throw new PluginConfigurationException(
                        "schema: exactly one source is required — 'file' (+ rawType + compiler) or "
                                + "'service' + 'contentId'; not both");
            }
            if (!fileSource && !refSource) {
                throw new PluginConfigurationException(
                        "schema: exactly one source is required — 'file' (+ rawType + compiler) or "
                                + "'service' + 'contentId'");
            }
            if (fileSource) {
                if (rawType == null) {
                    throw new PluginConfigurationException(
                            "schema.file requires rawType (e.g. AVRO or JSON) — the file compiler cannot guess it");
                }
                if (compiler == null) {
                    throw new PluginConfigurationException(
                            "schema.file requires compiler — the plugin implementation name of the schema "
                                    + "compiler for this document (e.g. AvroSchemaCompiler, JsonSchemaCompiler)");
                }
            }
            else {
                // the registry-reference source
                if (service == null || contentId == null) {
                    throw new PluginConfigurationException(
                            "schema: 'service' and 'contentId' are required together — a registry reference "
                                    + "resolves one id of one registry");
                }
                if (rawType != null) {
                    throw new PluginConfigurationException(
                            "schema.rawType is only meaningful with schema.file — a registry reference takes "
                                    + "the raw type from the registry's response");
                }
                if (compiler != null) {
                    throw new PluginConfigurationException(
                            "schema.compiler is only meaningful with schema.file — a registry reference compiles "
                                    + "with the compilers the named registry service has loaded");
                }
            }
        }

        private static @edu.umd.cs.findbugs.annotations.Nullable String blankToNull(
                                                                                    @edu.umd.cs.findbugs.annotations.Nullable String value, String what) {
            if (value == null) {
                return null;
            }
            String trimmed = value.trim();
            if (trimmed.isEmpty()) {
                throw new PluginConfigurationException(what + " must not be blank");
            }
            return trimmed;
        }

        private static @edu.umd.cs.findbugs.annotations.Nullable String normaliseRawType(
                                                                                         @edu.umd.cs.findbugs.annotations.Nullable String rawType) {
            if (rawType == null) {
                return null;
            }
            String trimmed = rawType.trim();
            if (trimmed.isEmpty()) {
                throw new PluginConfigurationException("schema.rawType must not be blank");
            }
            if (!RAW_SCHEMA_TYPE.matcher(trimmed).matches()) {
                throw new PluginConfigurationException(
                        "schema.rawType must be a printable open token (letters, digits, '.', '-', '_'), was: '"
                                + trimmed + "'");
            }
            return trimmed;
        }
    }

    /** Normalises and validates the members at binding time. */
    public SchemaResolutionConfig {
        framing = blankToNull(framing, "framing");
        service = blankToNull(service, "service");
        idHeader = blankToNull(idHeader, "idHeader");
        if (idBytes != null && idBytes != HeaderFraming.INT32_BYTES && idBytes != HeaderFraming.INT64_BYTES) {
            throw new PluginConfigurationException(
                    "idBytes must be 4 (Confluent-style) or 8 (Apicurio-native-style); was " + idBytes);
        }
        if (framing != null) {
            framing = framing.toLowerCase(java.util.Locale.ROOT);
        }
        boolean framedShape = framing != null;
        if (framedShape && schema != null) {
            throw new PluginConfigurationException(
                    "framing and schema are mutually exclusive — a framed member's identity travels in its "
                            + "frame; a configured schema attaches by configuration. Pick one shape");
        }
        if (!framedShape && schema == null) {
            throw new PluginConfigurationException(
                    "exactly one shape is required — 'framing' (+ service) for framed members, or 'schema' "
                            + "for a schema attached by configuration");
        }
        if (schema != null) {
            if (service != null) {
                throw new PluginConfigurationException(
                        "service is only meaningful for a framed configuration — the configured-schema shape "
                                + "names its registry inside 'schema' (schema.service)");
            }
            if (idHeader != null || idBytes != null) {
                throw new PluginConfigurationException(
                        "idHeader/idBytes are only meaningful for framing: header — a configured schema has no frame");
            }
        }
    }

    private static @edu.umd.cs.findbugs.annotations.Nullable String blankToNull(
                                                                                @edu.umd.cs.findbugs.annotations.Nullable String value, String what) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            throw new PluginConfigurationException(what + " must not be blank");
        }
        return trimmed;
    }
}
