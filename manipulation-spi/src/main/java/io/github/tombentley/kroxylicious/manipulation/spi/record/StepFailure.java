/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A failed step outcome: why the record could not be processed, and where the failure originated.
 *
 * <p>The attribution is a guarantee: {@code stepIndex} is the 0-based position of the failing step in the
 * configured sequence of steps, and {@code pluginName} is the plugin name the failing step was configured with.
 * A {@code StepFailure} may be passed through from an earlier step unchanged; in that case the attribution
 * still names the step that originally failed, not any step that passed it on.</p>
 *
 * <p>Steps that do not absorb failures return an incoming {@code StepFailure} unchanged. The first step to
 * return a {@link StepEdit} instead absorbs the failure; a record that passes every step without absorption
 * is reported to the flow's terminal failure handling.</p>
 *
 * @param cause the failure (never null)
 * @param stepIndex the 0-based index of the failing step in the configured sequence (must be &ge; 0)
 * @param pluginName the plugin name the failing step was configured with (never null nor empty)
 */
@SuppressFBWarnings("EI_EXPOSE_REP") // the cause IS the payload of the record, exactly like ResolvedRecord; see the class contract
public record StepFailure(TransformException cause, int stepIndex, String pluginName) implements StepOutcome {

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
