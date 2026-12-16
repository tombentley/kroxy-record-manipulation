/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;

/**
 * A successful step outcome: the edit to apply to the record. Use {@link RecordEdit#keep()} for "no change".
 *
 * <p>There is no null-outcome shorthand; a null edit is never accepted. The edit in a {@code StepEdit} may
 * {@linkplain RecordEdit#drop() drop} the record — whether a drop is permitted depends on the flow the step runs
 * in, not on anything the step can see; flows where a drop is rejected fail the record instead.</p>
 *
 * @param edit the edit to apply (never null)
 */
public record StepEdit(RecordEdit edit) implements StepOutcome {

    /**
     * Creates a step edit outcome.
     * @param edit the edit to apply (never null)
     * @throws NullPointerException if {@code edit} is null
     */
    public StepEdit {
        Objects.requireNonNull(edit, "edit");
    }
}
