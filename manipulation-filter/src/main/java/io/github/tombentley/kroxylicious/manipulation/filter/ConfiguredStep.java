/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;

/**
 * The runtime form of one configured record-axis step: the plugin name it was configured with, its configured
 * transform, and the error policy in effect for the manipulation the step was configured in (its own, or the
 * filter-wide default it inherits). Used for failure attribution.
 *
 * <p>The position of a step in the pipeline applied to a record — the configured order of the manipulations, and
 * within each, the configured order of the steps — is the step's <em>pipeline index</em>. It is assigned per
 * partition at transform time, not stored here.</p>
 *
 * @param plugin the plugin name the step was configured with (never null nor empty)
 * @param transform the transform configured at startup (never null)
 * @param errorPolicy the error policy in effect for the manipulation the step belongs to (never null)
 */
public record ConfiguredStep(String plugin, RecordTransform transform, ErrorPolicy errorPolicy) {

    /**
     * Creates a configured step.
     * @param plugin the plugin name (never null nor empty)
     * @param transform the configured transform (never null)
     * @param errorPolicy the error policy in effect (never null)
     * @throws NullPointerException if any argument is null
     * @throws IllegalArgumentException if {@code plugin} is empty
     */
    public ConfiguredStep {
        Objects.requireNonNull(plugin, "plugin must not be null");
        if (plugin.isEmpty()) {
            throw new IllegalArgumentException("plugin must not be empty");
        }
        Objects.requireNonNull(transform, "transform must not be null");
        Objects.requireNonNull(errorPolicy, "errorPolicy must not be null");
    }
}
