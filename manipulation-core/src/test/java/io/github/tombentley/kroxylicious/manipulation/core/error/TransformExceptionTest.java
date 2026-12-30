/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import java.lang.reflect.Modifier;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link TransformException}: the two failure cases, the sealed hierarchy, and the unchecked nature
 * of the exception.
 */
class TransformExceptionTest {

    @Test
    void permanentFailuresArePermanentTransformExceptions() {
        assertThat(new PermanentTransformException("boom")).isInstanceOf(PermanentTransformException.class)
                .isInstanceOf(TransformException.class);
    }

    @Test
    void temporaryFailuresAreTemporaryTransformExceptions() {
        assertThat(new TemporaryTransformException("boom")).isInstanceOf(TemporaryTransformException.class)
                .isInstanceOf(TransformException.class);
    }

    @Test
    void casesAreNotSubtypesOfEachOther() {
        assertThat(PermanentTransformException.class.isInstance(new TemporaryTransformException("boom"))).isFalse();
        assertThat(TemporaryTransformException.class.isInstance(new PermanentTransformException("boom"))).isFalse();
    }

    @Test
    void permanentWithCausePreservesMessageAndCause() {
        RuntimeException cause = new RuntimeException("root");
        PermanentTransformException e = new PermanentTransformException("boom", cause);
        assertThat(e.getMessage()).isEqualTo("boom");
        assertThat(e.getCause()).isSameAs(cause);
    }

    @Test
    void temporaryWithCausePreservesMessageAndCause() {
        RuntimeException cause = new RuntimeException("root");
        TemporaryTransformException e = new TemporaryTransformException("boom", cause);
        assertThat(e.getMessage()).isEqualTo("boom");
        assertThat(e.getCause()).isSameAs(cause);
    }

    @Test
    void constructorsRejectNullMessages() {
        assertThatThrownBy(() -> new PermanentTransformException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new PermanentTransformException(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TemporaryTransformException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TemporaryTransformException(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void constructorsRejectNullCauses() {
        assertThatThrownBy(() -> new PermanentTransformException("boom", null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TemporaryTransformException("boom", null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void transformExceptionIsUncheckedAndSealedOverExactlyTheTwoCases() {
        // The set of permitted cases is fixed for the SPI major: adding a third case is MAJOR. Subclassing a
        // case remains additive (MINOR), so plugin code can add structure of its own.
        assertThat(RuntimeException.class.isAssignableFrom(TransformException.class)).isTrue();
        assertThat(Modifier.isAbstract(TransformException.class.getModifiers())).isTrue();
        assertThat(TransformException.class.isSealed()).isTrue();
        assertThat(TransformException.class.getPermittedSubclasses())
                .containsExactlyInAnyOrder(PermanentTransformException.class, TemporaryTransformException.class);
    }

    @Test
    void casesAreNonSealedSoPluginsCanSubclassThem() {
        assertThat(PermanentTransformException.class.isSealed()).isFalse();
        assertThat(TemporaryTransformException.class.isSealed()).isFalse();
    }

    @Test
    void casesAreExhaustivelyHandledWithoutADefaultArm() {
        // Compilation of this method is the test: if a new permit is added, the switch stops being exhaustive
        // and this file no longer compiles.
        TransformException e = new PermanentTransformException("boom");
        String branch = switch (e) {
            case PermanentTransformException permanent -> "permanent";
            case TemporaryTransformException temporary -> "temporary";
        };
        assertThat(branch).isEqualTo("permanent");
    }
}
