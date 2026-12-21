/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Shape tests for the {@link StepOutcome} union: the sealed hierarchy's permitted types, and the validation
 * performed by the outcome records.
 */
class StepOutcomeTest {

    @Test
    void outcomeIsSealedOverExactlyTheOneStepOutcome() {
        assertThat(StepOutcome.class.isSealed()).isTrue();
        assertThat(StepOutcome.class.getPermittedSubclasses())
                .containsExactly(StepEdit.class);
    }

    @Test
    void failureIsNotAnOutcome() {
        // the failure channel is exceptional: StepFailure is a report manufactured by the machinery, never a
        // returnable outcome
        assertThat(StepOutcome.class.isAssignableFrom(StepFailure.class)).isFalse();
    }

    @Test
    void outcomeIsExhaustivelyHandledWithoutADefaultArm() {
        // Compilation of this method is the test: if a new permit is added, the switch stops being exhaustive
        // and this file no longer compiles.
        StepOutcome outcome = new StepEdit(RecordEdit.keep());
        String branch = switch (outcome) {
            case StepEdit e -> "edit";
        };
        assertThat(branch).isEqualTo("edit");
    }

    @Test
    void stepEditRequiresANonNullEdit() {
        assertThatThrownBy(() -> new StepEdit(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void stepEditCarriesTheEditUnchanged() {
        RecordEdit edit = RecordEdit.value(ByteBuffer.allocate(1));
        assertThat(new StepEdit(edit).edit()).isSameAs(edit);
    }

    @Test
    void stepFailureRequiresANonNullCause() {
        assertThatThrownBy(() -> new StepFailure(null, 0, "plugin"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void stepFailureRequiresANonNegativeStepIndex() {
        TransformException cause = new PermanentTransformException("boom");
        assertThatThrownBy(() -> new StepFailure(cause, -1, "plugin"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stepFailureRequiresANonNullPluginName() {
        TransformException cause = new PermanentTransformException("boom");
        assertThatThrownBy(() -> new StepFailure(cause, 0, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void stepFailureRequiresANonEmptyPluginName() {
        TransformException cause = new PermanentTransformException("boom");
        assertThatThrownBy(() -> new StepFailure(cause, 0, ""))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stepFailureZeroStepIndexIsAccepted() {
        TransformException cause = new TemporaryTransformException("boom");
        StepFailure failure = new StepFailure(cause, 0, "plugin");
        assertThat(failure.stepIndex()).isZero();
        assertThat(failure.pluginName()).isEqualTo("plugin");
        assertThat(failure.cause()).isSameAs(cause);
    }

    @Test
    void aFailureCarriesStepIndexAndPluginNameAcrossTheReport() {
        // the machinery attributes; the failure report is what travels, never a fabricated outcome
        TransformException cause = new PermanentTransformException("boom");
        StepFailure original = new StepFailure(cause, 3, "registry");
        StepFailure reported = new StepFailure(original.cause(), original.stepIndex(), original.pluginName());
        assertThat(reported).isEqualTo(original);
    }
}
