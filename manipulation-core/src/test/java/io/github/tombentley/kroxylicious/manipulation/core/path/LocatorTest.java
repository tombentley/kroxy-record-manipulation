/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LocatorTest {

    @Test
    void rootIsEmptyString() {
        assertThat(Locator.build(List.of())).isEmpty();
        assertThat(Locator.parse("")).isEmpty();
    }

    @Test
    void singleToken() {
        assertThat(Locator.build(List.of("card"))).isEqualTo("/card");
        assertThat(Locator.parse("/card")).containsExactly("card");
    }

    @Test
    void multipleTokens() {
        assertThat(Locator.build(List.of("card", "number"))).isEqualTo("/card/number");
        assertThat(Locator.parse("/card/number")).containsExactly("card", "number");
    }

    @Test
    void tildeAndSlashAreEscaped() {
        assertThat(Locator.build(List.of("a~b", "c/d"))).isEqualTo("/a~0b/c~1d");
        assertThat(Locator.parse("/a~0b/c~1d")).containsExactly("a~b", "c/d");
    }

    @Test
    void combinedEscapes() {
        assertThat(Locator.build(List.of("~/~"))).isEqualTo("/~0~1~0");
        assertThat(Locator.parse("/~0~1~0")).containsExactly("~/~");
    }

    @Test
    void controlCharactersPassThroughRaw() {
        List<String> tokens = List.of("a\u0000b", "c\u001Fd");
        String locator = Locator.build(tokens);
        assertThat(locator).isEqualTo("/a\u0000b/c\u001Fd");
        assertThat(Locator.parse(locator)).containsExactlyElementsOf(tokens);
    }

    @Test
    void unicodePassesThroughRaw() {
        List<String> tokens = List.of("naïve", "🙂", "Δοκιμή");
        assertThat(Locator.parse(Locator.build(tokens))).containsExactlyElementsOf(tokens);
    }

    @Test
    void emptyTokensAreKept() {
        assertThat(Locator.build(List.of("a", "", "b"))).isEqualTo("/a//b");
        assertThat(Locator.parse("/a//b")).containsExactly("a", "", "b");
        assertThat(Locator.parse("/a/")).containsExactly("a", "");
        assertThat(Locator.parse("/")).containsExactly("");
    }

    @Test
    void arrayIndicesAreDecimalTokensAndNamesAreNotInterpreted() {
        assertThat(Locator.build(List.of("users", "0", "name"))).isEqualTo("/users/0/name");
        assertThat(Locator.parse("/users/0/name")).containsExactly("users", "0", "name");
    }

    @Test
    void leadingZeroTokensAreNotIndices() {
        assertThat(Locator.parse("/a/01")).containsExactly("a", "01");
    }

    @Test
    void hashIsAnOrdinaryTokenToTheLocator() {
        assertThat(Locator.parse("/a/#42")).containsExactly("a", "#42");
        assertThat(Locator.build(List.of("a", "#42"))).isEqualTo("/a/#42");
    }

    @Test
    void pointerNotStartingWithSlashIsRejected() {
        assertThatThrownBy(() -> Locator.parse("a/b"))
                .isInstanceOfSatisfying(LocatorException.class, e -> {
                    assertThat(e.offset()).isZero();
                    assertThat(e.reason()).contains("'/'");
                });
    }

    @Test
    void bareTildeIsRejected() {
        assertThatThrownBy(() -> Locator.parse("/a/~"))
                .isInstanceOfSatisfying(LocatorException.class, e -> assertThat(e.offset()).isEqualTo(3));
    }

    @Test
    void unknownEscapeIsRejected() {
        assertThatThrownBy(() -> Locator.parse("/a/~2"))
                .isInstanceOfSatisfying(LocatorException.class, e -> {
                    assertThat(e.offset()).isEqualTo(3);
                    assertThat(e.reason()).contains("'0' or '1'");
                });
    }

    @Test
    void tildeAtEndIsRejected() {
        assertThatThrownBy(() -> Locator.parse("/a/b~"))
                .isInstanceOfSatisfying(LocatorException.class, e -> assertThat(e.offset()).isEqualTo(4));
    }

    @Test
    void parseOutputIsUnmodifiable() {
        List<String> tokens = Locator.parse("/a/b");
        assertThatThrownBy(() -> tokens.add("c"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void nullTokensRejected() {
        assertThatThrownBy(() -> Locator.build(java.util.Arrays.asList("a", null)))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void escapeDelegatesCorrectly() {
        assertThat(Locator.escape("~")).isEqualTo("~0");
        assertThat(Locator.escape("/")).isEqualTo("~1");
        assertThat(Locator.escape("plain")).isEqualTo("plain");
        assertThat(Locator.escape("~/")).isEqualTo("~0~1");
    }
}
