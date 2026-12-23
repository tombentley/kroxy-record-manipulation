/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Seeded, deterministic property tests — no randomness between runs, no property-testing framework dependency.
 * The seed is fixed; the generated corpus covers the hostile corners: {@code ~}, {@code /}, quotes, backslashes,
 * whitespace, control characters, unicode, empty tokens and pointer-hostile spellings.
 */
class PathPropertyTest {

    private static final long SEED = 20261223L;
    private static final int ITERATIONS = 1000;

    private static final String[] TOKEN_PIECES = {
            "a", "b", "0", "1", "01", "00", "10", "2147483647", "2147483648", "99999999999999999999",
            "~", "/", "'", "\\", "\"", " ", "\t", "\n", "*", "..", ".", "$", "[", "]",
            "é", "🙂", "Δοκιμή",
            "\u0000", "\u001F", "\u007F",
            "card", "number", "-1", "0x10", "e",
    };

    private final Random random = new Random(SEED);

    private String randomToken() {
        int length = random.nextInt(5); // includes 0: the empty token
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < length; i++) {
            sb.append(TOKEN_PIECES[random.nextInt(TOKEN_PIECES.length)]);
        }
        return sb.toString();
    }

    private List<String> randomTokenList() {
        int length = random.nextInt(6); // includes 0: the root
        List<String> tokens = new ArrayList<>(length);
        for (int i = 0; i < length; i++) {
            tokens.add(randomToken());
        }
        return tokens;
    }

    /**
     * A token is accepted as a selector unless it is an all-ASCII-digit string with a leading zero (rejected as
     * a malformed index) or a canonical decimal outside the int range (rejected as out of range).
     */
    private static boolean isPointerAcceptedToken(String token) {
        boolean digits = !token.isEmpty()
                && token.chars().allMatch(c -> c >= '0' && c <= '9');
        if (!digits) {
            return true;
        }
        if (token.charAt(0) == '0') {
            return token.length() == 1;
        }
        try {
            Integer.parseInt(token);
            return true;
        }
        catch (NumberFormatException e) {
            return false;
        }
    }

    /**
     * A pointer is compilable as a selector when it is non-empty, contains no {@code #} (reserved pre-pass) and
     * every token is accepted.
     */
    private static boolean isCompileablePointer(String pointer, List<String> tokens) {
        if (pointer.isEmpty()) {
            return false;
        }
        return pointer.indexOf('#') < 0
                && tokens.stream().allMatch(PathPropertyTest::isPointerAcceptedToken);
    }

    @Test
    void locatorBuildParseRoundTrips() {
        for (int i = 0; i < ITERATIONS; i++) {
            List<String> tokens = randomTokenList();
            String locator = Locator.build(tokens);
            try {
                assertThat(Locator.parse(locator))
                        .as("round-trip of %s (iteration %d)", locator, i)
                        .containsExactlyElementsOf(tokens);
            }
            catch (AssertionError e) {
                throw new AssertionError("seed " + SEED + ", iteration " + i + ", tokens " + tokens, e);
            }
        }
    }

    @Test
    void pointerAcceptedAsSelectorRoundTripsThroughEmit() {
        int checked = 0;
        for (int i = 0; i < ITERATIONS; i++) {
            List<String> tokens = randomTokenList();
            String pointer = Locator.build(tokens);
            if (!isCompileablePointer(pointer, tokens)) {
                continue;
            }
            PathProgram program = PathProgram.compile(pointer);
            String reemitted = program.emit();
            PathProgram recompiled = PathProgram.compile(reemitted);
            try {
                assertThat(recompiled.segments())
                        .as("emit round-trip of pointer %s via %s (iteration %d)", pointer, reemitted, i)
                        .containsExactlyElementsOf(program.segments());
            }
            catch (AssertionError e) {
                throw new AssertionError("seed " + SEED + ", iteration " + i + ", pointer " + pointer
                        + ", reemitted " + reemitted, e);
            }
            checked++;
        }
        assertThat(checked).as("compileable pointers generated").isGreaterThan(ITERATIONS / 4);
    }

    @Test
    void emitIsAFixedPoint() {
        for (int i = 0; i < ITERATIONS; i++) {
            List<String> tokens = randomTokenList();
            String pointer = Locator.build(tokens);
            if (!isCompileablePointer(pointer, tokens)) {
                continue;
            }
            String once = PathProgram.compile(pointer).emit();
            String twice = PathProgram.compile(once).emit();
            try {
                assertThat(twice).as("emit fixed-point of %s (iteration %d)", pointer, i).isEqualTo(once);
            }
            catch (AssertionError e) {
                throw new AssertionError("seed " + SEED + ", iteration " + i + ", pointer " + pointer, e);
            }
        }
    }

    @Test
    void hostileWellFormedInputsTerminate() {
        StringBuilder manyChildSegments = new StringBuilder("$");
        for (int i = 0; i < 500; i++) {
            manyChildSegments.append(".a");
        }
        assertThatCode(() -> PathProgram.compile(manyChildSegments.toString())).doesNotThrowAnyException();
        assertThatCode(() -> PathProgram.compile("$" + "..x".repeat(300))).doesNotThrowAnyException();
    }
}
