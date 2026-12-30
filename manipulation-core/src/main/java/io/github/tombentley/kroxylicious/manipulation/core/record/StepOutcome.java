/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

/**
 * The outcome of one step applied to one record: either changes to make to the record, or nothing.
 *
 * <p>This type is sealed; the permitted subtypes are fixed for the lifetime of an SPI major version, so
 * exhaustive pattern matching without a default arm is safe within a major version.</p>
 *
 * <p>A failure is not an outcome. A step signals failure by throwing, or by completing its stage
 * exceptionally; the machinery turns that into a {@link StepFailure} report. The report is never something
 * a step returns or fabricates: it travels on a separate channel, from the machinery to the next steps'
 * {@code recover} method, and finally to the flow's terminal failure handling.</p>
 */
public sealed interface StepOutcome permits StepEdit {
}
