/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Configuration for the {@code SynthesizeIfNull} step.
 * @param value the bytes to synthesize, decoded with {@code encoding} (required, at least one byte after decoding)
 * @param encoding how {@code value} is decoded: {@code utf8} (the default), {@code base64} or {@code hex};
 *                 case-insensitive, and {@code -}/{@code _} are ignored ({@code UTF-8} binds as {@code utf8})
 */
public record SynthesizeIfNullConfig(@JsonProperty(value = "value", required = true) String value,
                                     @JsonProperty("encoding") String encoding) {}
