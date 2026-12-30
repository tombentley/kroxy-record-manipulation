/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A minimal in-test binding-shaped implementation pinning that {@link Match} is implementable by a caller
 * outside this package, with binding-defined types behind the {@code Object} accessors.
 */
class MatchContractTest {

    static final class StubMatch implements Match {
        private final String locator;
        private final List<String> mutations = new ArrayList<>();

        StubMatch(String locator) {
            this.locator = locator;
        }

        @Override
        public String locator() {
            return locator;
        }

        @Override
        public Object value() {
            return "value";
        }

        @Override
        public Object position() {
            return "position";
        }

        @Override
        public void replace(Object newValue) {
            mutations.add(String.valueOf(newValue));
        }

        List<String> mutations() {
            return mutations;
        }
    }

    @Test
    void rootMatchCarriesEmptyLocator() {
        Match root = new StubMatch("");
        assertThat(root.locator()).isEmpty();
    }

    @Test
    void locatorEscapesPerRfc6901() {
        Match match = new StubMatch(Locator.build(List.of("a/b", "c~d", "7")));
        assertThat(match.locator()).isEqualTo("/a~1b/c~0d/7");
    }

    @Test
    void replaceIsBindingDefined() {
        StubMatch match = new StubMatch("/x");
        match.replace("new");
        assertThat(match.mutations()).containsExactly("new");
    }

    @Test
    void segmentAndSelectorRejectNullComponents() {
        assertThatThrownBy(() -> new Segment(null, new Selector.Wildcard()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Segment(Segment.Axis.CHILD, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Selector.Name(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void descendantIndexIsRejectedAtConstruction() {
        assertThatThrownBy(() -> new Segment(Segment.Axis.DESCENDANT, new Selector.Index(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void negativeIndexIsRejectedAtConstruction() {
        assertThatThrownBy(() -> new Selector.Index(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
