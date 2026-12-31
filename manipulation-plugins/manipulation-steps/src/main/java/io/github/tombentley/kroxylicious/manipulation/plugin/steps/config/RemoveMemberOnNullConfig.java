/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps.config;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Configuration for the RemoveMemberOnNull step.
 * @param match the presence cases to clear on: a list of {@code null} and/or {@code empty}; absent means
 *              {@code [null]}. An unquoted {@code null} entry (YAML) is the {@code null} token.
 */
public record RemoveMemberOnNullConfig(@JsonProperty("match") List<String> match) {

    /** Defensive copy that preserves (rather than NPEs on) the null entries YAML binds for unquoted {@code null}. */
    public RemoveMemberOnNullConfig {
        match = match == null ? null : Collections.unmodifiableList(new ArrayList<>(match));
    }
}
