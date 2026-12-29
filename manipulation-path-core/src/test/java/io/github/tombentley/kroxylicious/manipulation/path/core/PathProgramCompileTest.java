/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PathProgramCompileTest {

    private static List<Segment> segments(String selector) {
        return PathProgram.compile(selector).segments();
    }

    private static Segment child(Selector selector) {
        return new Segment(Segment.Axis.CHILD, selector);
    }

    private static Segment descendant(Selector selector) {
        return new Segment(Segment.Axis.DESCENDANT, selector);
    }

    private static Selector name(String value) {
        return new Selector.Name(value);
    }

    @Test
    void rootOnly() {
        PathProgram program = PathProgram.compile("$");
        assertThat(program.segments()).isEmpty();
        assertThat(program.emit()).isEqualTo("$");
    }

    @Test
    void cardNumber() {
        assertThat(segments("$.card.number"))
                .containsExactly(child(name("card")), child(name("number")));
    }

    @Test
    void deepScan() {
        assertThat(segments("$..cvv"))
                .containsExactly(descendant(name("cvv")));
    }

    @Test
    void wildcardAndArrayIndex() {
        assertThat(segments("$.a[*].b"))
                .containsExactly(child(name("a")), child(new Selector.Wildcard()), child(name("b")));
    }

    @Test
    void arrayIndexSelector() {
        assertThat(segments("$.a[0]"))
                .containsExactly(child(name("a")), child(new Selector.Index(0)));
        assertThat(segments("$.a[42]"))
                .containsExactly(child(name("a")), child(new Selector.Index(42)));
    }

    @Test
    void bracketQuotedNames() {
        assertThat(segments("$['card number']['x']"))
                .containsExactly(child(name("card number")), child(name("x")));
    }

    @Test
    void quotedEscapes() {
        assertThat(segments("$['a\\'b']")).containsExactly(child(name("a'b")));
        assertThat(segments("$['a\\\\b']")).containsExactly(child(name("a\\b")));
    }

    @Test
    void emptyQuotedNameIsAName() {
        assertThat(segments("$['']")).containsExactly(child(name("")));
    }

    @Test
    void childWildcard() {
        assertThat(segments("$.*")).containsExactly(child(new Selector.Wildcard()));
        assertThat(segments("$[*]")).containsExactly(child(new Selector.Wildcard()));
    }

    @Test
    void descendantWildcard() {
        assertThat(segments("$..*")).containsExactly(descendant(new Selector.Wildcard()));
    }

    @Test
    void descendantQuotedName() {
        assertThat(segments("$..['a b']")).containsExactly(descendant(name("a b")));
    }

    @Test
    void whitespaceIsInsignificant() {
        assertThat(segments("  $ . card [ 'x' ] . b [ 0 ]  "))
                .containsExactly(child(name("card")), child(name("x")), child(name("b")), child(new Selector.Index(0)));
    }

    @Test
    void unicodeNames() {
        assertThat(segments("$.naïve.🙂"))
                .containsExactly(child(name("naïve")), child(name("🙂")));
    }

    @Test
    void pointerIsAcceptedAndMeansExactlyWhatItNames() {
        assertThat(segments("/card/number"))
                .containsExactly(child(name("card")), child(name("number")));
    }

    @Test
    void pointerTokensEscapeAndUnescape() {
        assertThat(segments("/a~1b/c~0d"))
                .containsExactly(child(name("a/b")), child(name("c~d")));
    }

    @Test
    void pointerCanonicalDecimalIsAnIndex() {
        assertThat(segments("/users/0/name"))
                .containsExactly(child(name("users")), child(new Selector.Index(0)), child(name("name")));
        assertThat(segments("/users/10")).containsExactly(child(name("users")), child(new Selector.Index(10)));
    }

    @Test
    void pointerNonDecimalTokensAreNames() {
        assertThat(segments("/users/-1/name"))
                .containsExactly(child(name("users")), child(name("-1")), child(name("name")));
        assertThat(segments("/users/0x10")).containsExactly(child(name("users")), child(name("0x10")));
    }

    @Test
    void pointerEmptySegmentsAndTrailingSlashAreEmptyNames() {
        assertThat(segments("/a//b")).containsExactly(child(name("a")), child(name("")), child(name("b")));
        assertThat(segments("/a/")).containsExactly(child(name("a")), child(name("")));
        assertThat(segments("/")).containsExactly(child(name("")));
    }

    @Test
    void pointerWhitespaceIsSignificant() {
        assertThat(segments("/a b/c"))
                .containsExactly(child(name("a b")), child(name("c")));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // empty and near-empty
            "", "   ",
            // negative and zero-padded indices
            "$.a[-1]", "$.a[01]", "$.a[00]", "$.a[010]",
            // reserved field-number family, everywhere # appears
            "#42", "$#", "$.a#42", "$['a#42']", "$..#",
            // trailing garbage
            "x", "$.a x", "$.a['b'] x", "$$", "$*", "$.a $.b",
            // unterminated constructs
            "$[", "$.a[", "$.a[0", "$['unterminated", "$.", "$..",
            // bad escapes
            "$['a\\x']", "$['a\\",
            // brackets out of place
            "$.a['b'", "$.[", "$.]", "$[]", "$..[", "$..[0]", "$..['a'",
            // indices out of range
            "$.a[99999999999999999999]", "$.a[2147483648]",
            // pointer-mode rejections
            "/a/01", "/a/00", "/a/99999999999999999999",
    })
    void compileRejected(String source) {
        assertThatThrownBy(() -> PathProgram.compile(source))
                .isInstanceOf(PathSelectionException.class);
    }

    @Test
    void emptySelectorNamesOffsetAndReason() {
        assertThatThrownBy(() -> PathProgram.compile(""))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.reason()).contains("empty selector");
                    assertThat(e.offset()).isZero();
                });
    }

    @Test
    void negativeIndexNamesOffsetAndReason() {
        assertThatThrownBy(() -> PathProgram.compile("$.a[-1]"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(4);
                    assertThat(e.reason()).contains("negative");
                });
    }

    @Test
    void leadingZeroIndexNamesOffsetAndReason() {
        assertThatThrownBy(() -> PathProgram.compile("$.a[01]"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(4);
                    assertThat(e.reason()).contains("leading zeros");
                });
    }

    @Test
    void reservedHashNamesOffset() {
        assertThatThrownBy(() -> PathProgram.compile("$.a#42"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(3);
                    assertThat(e.reason()).contains("reserved");
                });
    }

    @Test
    void trailingGarbageNamesOffset() {
        assertThatThrownBy(() -> PathProgram.compile("$.a['b'] x"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(9);
                    assertThat(e.reason()).contains("unexpected character");
                });
    }

    @Test
    void unterminatedQuoteNamesOpeningQuoteOffset() {
        assertThatThrownBy(() -> PathProgram.compile("$.a['unterminated"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(4);
                    assertThat(e.reason()).contains("unterminated");
                });
    }

    @Test
    void badPointerEscapeIsALocatorFailure() {
        assertThatThrownBy(() -> PathProgram.compile("/a/~2"))
                .isInstanceOfSatisfying(LocatorException.class, e -> {
                    assertThat(e.offset()).isEqualTo(3);
                    assertThat(e.reason()).contains("'0' or '1'");
                });
    }

    @Test
    void pointerWithOverflowingCanonicalDecimalRejected() {
        assertThatThrownBy(() -> PathProgram.compile("/a/2147483648"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> assertThat(e.reason()).contains("out of range"));
    }

    @Test
    void indexOutOfRangeInSubscript() {
        assertThatThrownBy(() -> PathProgram.compile("$.a[2147483648]"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> assertThat(e.reason()).contains("out of range"));
    }

    @Test
    void invalidPointerModeLeadingZero() {
        assertThatThrownBy(() -> PathProgram.compile("/a/01"))
                .isInstanceOfSatisfying(PathCompileException.class, e -> {
                    assertThat(e.offset()).isEqualTo(3);
                    assertThat(e.reason()).contains("leading zeros");
                });
    }

    @Test
    void errorMessageNamesOffsetAndSelector() {
        assertThatThrownBy(() -> PathProgram.compile("$.a[-1]"))
                .hasMessageContaining("offset 4")
                .hasMessageContaining("$.a[-1]");
    }

    @Test
    void nullSelectorRejected() {
        assertThatThrownBy(() -> PathProgram.compile(null))
                .isInstanceOf(NullPointerException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "$", "$.card.number", "$..cvv", "$.a[*].b", "$['a b']", "$.a[0]", "$..*", "$..['a b']",
            "$['naïve']", "$['a\\'b']", "$['a\\\\b']", "$.0", "$['']", "/a/b", "/a~1b/~0", "/", "/a//b",
    })
    void emitCompileRoundTrips(String source) {
        PathProgram first = PathProgram.compile(source);
        String emitted = first.emit();
        PathProgram second = PathProgram.compile(emitted);
        assertThat(second.segments()).containsExactlyElementsOf(first.segments());
    }

    @Test
    void emitIsCanonical() {
        assertThat(PathProgram.compile("$..['a b']").emit()).isEqualTo("$..['a b']");
        assertThat(PathProgram.compile("$['a b']").emit()).isEqualTo("$['a b']");
        assertThat(PathProgram.compile("  $ . a [*]  ").emit()).isEqualTo("$.a.*");
        assertThat(PathProgram.compile("/users/0/name").emit()).isEqualTo("$.users[0].name");
        assertThat(PathProgram.compile("/a b").emit()).isEqualTo("$['a b']");
    }

    @Test
    void predicateIsNeverNullAndAcceptsInV1() {
        PathProgram program = PathProgram.compile("$.card.number");
        assertThat(program.predicate()).isNotNull();
        assertThat(program.predicate().accept(new Object())).isTrue();
        assertThat(program.predicate().accept("anything")).isTrue();
        assertThat(program.predicate().accept(null)).isTrue();
    }

    @Test
    void sourceIsRetained() {
        assertThat(PathProgram.compile("$.a").source()).isEqualTo("$.a");
        assertThat(PathProgram.compile("/a~1b").source()).isEqualTo("/a~1b");
    }

    @Test
    void programToStringIsTheCanonicalEmit() {
        assertThat(PathProgram.compile("  $ . a  ").toString()).isEqualTo("$.a");
    }
}
