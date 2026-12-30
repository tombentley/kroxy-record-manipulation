/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Configuration for the {@code InjectHeader} step.
 * @param key the header key to set (required, non-empty)
 * @param value the static header value, encoded as UTF-8 (required)
 * @param replace which existing header to replace when one or more headers with {@code key} exist:
 *         {@code first}, {@code last} (the default) or {@code none} (keep the existing headers untouched)
 * @param whenAbsent what to do when no header with {@code key} exists: {@code noop},
 *         {@code addFirst} or {@code addLast} (the default)
 */
public record InjectHeaderConfig(@JsonProperty String key, @JsonProperty String value, @JsonProperty String replace,
                                 @JsonProperty String whenAbsent) {}
