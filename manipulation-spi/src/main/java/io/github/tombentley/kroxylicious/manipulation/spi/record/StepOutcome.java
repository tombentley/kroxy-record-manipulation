/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

/**
 * The outcome of one step applied to one record. Every step produces exactly one outcome per record:
 * either a {@link StepEdit} — the changes to make to the record — or a {@link StepFailure} — why the
 * record could not be processed, together with where the failure originated.
 *
 * <p>This type is sealed; the permitted subtypes are fixed for the lifetime of an SPI major version, so
 * exhaustive pattern matching without a default arm is safe within a major version.</p>
 */
public sealed interface StepOutcome permits StepEdit, StepFailure {
}
