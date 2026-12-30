/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.internal;

/**
 * The timestamp transform a {@code BatchEdit} carries: keep, shift by a delta, or set to one value.
 *
 * <p>Internal to the manipulation engine — never part of the plugin-facing contract and never covered by the
 * SPI-compatibility policy. The wire encoder in {@code manipulation-filter} reads it; plugins must not reference
 * it (the plugin build enforces this).</p>
 */
public enum TimestampMode {
    KEEP,
    SHIFT,
    SET
}
