/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Configuration for the {@code OnError} step.
 * @param on which failures to absorb: {@code permanent} (the default) or {@code any}
 * @param substitute the edit to apply in place of a matching failure; at least one member must be set to true
 */
public record OnErrorConfig(@JsonProperty String on, @JsonProperty Substitute substitute) {

    /**
     * The members to clear when absorbing a failure.
     * @param clearKey set the record's key to null
     * @param clearValue set the record's value to null (a tombstone)
     * @param clearHeaders remove all of the record's headers
     */
    public record Substitute(@JsonProperty Boolean clearKey, @JsonProperty Boolean clearValue, @JsonProperty Boolean clearHeaders) {}
}
