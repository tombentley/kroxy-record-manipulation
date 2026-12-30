/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.error.TransformException;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A report of why the record could not be processed, and where the failure originated.
 *
 * <p>This is a report, not an outcome: the machinery manufactures it when a step signals failure by throwing or
 * by completing its stage exceptionally, and it is never something a step returns. The machinery reports it to
 * each subsequent step as the argument of {@code RecordTransform#recover} — a step that does not override
 * {@code recover} cannot see, attribute or erase the failure. A record that passes every step (or whose failures
 * are never absorbed) is reported to the flow's terminal failure handling.</p>
 *
 * <p>The attribution is a guarantee: {@code stepIndex} is the 0-based position of the failing step in the
 * configured sequence of steps, and {@code pluginName} is the plugin name the failing step was configured with.
 * These are set when the failure is manufactured and never rewritten afterwards: an exception out of a
 * {@code recover} does not displace the standing failure, and the first (earliest-origin) failure stands.</p>
 *
 * @param cause the failure (never null)
 * @param stepIndex the 0-based index of the failing step in the configured sequence (must be &ge; 0)
 * @param pluginName the plugin name the failing step was configured with (never null nor empty)
 */
@SuppressFBWarnings("EI_EXPOSE_REP") // the cause IS the payload of the record, exactly like ResolvedRecord; see the class contract
public record StepFailure(TransformException cause, int stepIndex, String pluginName) {

    /**
     * Creates a step failure.
     * @param cause the failure (never null)
     * @param stepIndex the 0-based index of the failing step in the configured sequence (must be &ge; 0)
     * @param pluginName the plugin name the failing step was configured with (never null nor empty)
     * @throws NullPointerException if {@code cause} or {@code pluginName} is null
     * @throws IllegalArgumentException if {@code stepIndex} is negative or {@code pluginName} is empty
     */
    @SuppressFBWarnings("EI_EXPOSE_REP2") // the exception IS the stored payload; retention is governed by the class contract
    public StepFailure {
        Objects.requireNonNull(cause, "cause");
        Objects.requireNonNull(pluginName, "pluginName");
        if (stepIndex < 0) {
            throw new IllegalArgumentException("stepIndex must be >= 0: " + stepIndex);
        }
        if (pluginName.isEmpty()) {
            throw new IllegalArgumentException("pluginName must not be empty");
        }
    }
}
