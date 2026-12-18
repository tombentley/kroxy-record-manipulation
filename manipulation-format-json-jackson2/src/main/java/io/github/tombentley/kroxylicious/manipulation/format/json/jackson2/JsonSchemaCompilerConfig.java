/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

/**
 * Configuration for the {@code JSON} schema compiler. Deliberately empty for now — the compiler honours no
 * switches. The record exists because the proxy's plugin framework binds every {@code @Plugin} against its
 * {@code configType}; an empty block binds an empty record.
 *
 * <p>Transitional: nothing binds against it yet, and an unconfigured compiler — every compiler today — is
 * used as-is without initialization.</p>
 */
public record JsonSchemaCompilerConfig() {}
