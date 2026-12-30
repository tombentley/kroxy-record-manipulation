/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DepthGuardTest {

    @Test
    void capIsFixedAt1024() {
        assertThat(DepthGuard.MAX_DEPTH).isEqualTo(1024);
    }

    @Test
    void zeroAndOneAreDepths() {
        assertThatCode(() -> DepthGuard.check(0)).doesNotThrowAnyException();
        assertThatCode(() -> DepthGuard.check(1)).doesNotThrowAnyException();
    }

    @Test
    void capDepthIsAllowed() {
        assertThatCode(() -> DepthGuard.check(1024)).doesNotThrowAnyException();
    }

    @Test
    void beyondTheCapTrips() {
        assertThatThrownBy(() -> DepthGuard.check(1025))
                .isInstanceOfSatisfying(PathTooDeepException.class, e -> assertThat(e.depth()).isEqualTo(1025));
        assertThatThrownBy(() -> DepthGuard.check(Integer.MAX_VALUE))
                .isInstanceOf(PathTooDeepException.class);
    }

    @Test
    void exceptionNamesDepthAndCap() {
        assertThatThrownBy(() -> DepthGuard.check(2048))
                .hasMessageContaining("2048")
                .hasMessageContaining("1024");
    }
}
