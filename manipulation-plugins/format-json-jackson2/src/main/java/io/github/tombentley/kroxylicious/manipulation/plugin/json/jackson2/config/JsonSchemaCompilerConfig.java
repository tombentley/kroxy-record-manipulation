/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

/**
 * Configuration for the {@code JSON} schema compiler. Deliberately empty — the compiler honours no switches.
 * The record exists because the proxy's plugin framework binds every {@code @Plugin} against its
 * {@code configType}; an empty block binds an empty record. An unconfigured compiler — every compiler today —
 * is used as-is without initialization.
 */
public record JsonSchemaCompilerConfig() {}
