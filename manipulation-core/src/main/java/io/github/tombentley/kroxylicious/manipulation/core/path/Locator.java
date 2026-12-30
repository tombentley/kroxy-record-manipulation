/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import java.util.ArrayList;
import java.util.List;

/**
 * RFC 6901 JSON Pointers: building them from raw tokens, and parsing them back into raw tokens.
 *
 * <p>A locator segment (a reference token) is a raw property name or map key — never escaped for display.
 * Escaping ({@code ~} → {@code ~0}, {@code /} → {@code ~1}) happens at the moment a locator is built, and is
 * undone at the moment one is parsed; the token in between is always the raw string. Control characters pass
 * through unmodified — escaping them is the job of whatever renders the locator (logs, problem reports), never
 * of this class. A locator is unbounded here; bounding belongs to the sink that renders it.</p>
 *
 * <p>{@code ""} is the root — the whole value — and parses to an empty token list. The empty token ({@code /})
 * and repeated ({@code /a//b}) and trailing ({@code /a/}) slashes are legitimate: an empty property name or map
 * key. A pointer that is not empty must start with {@code /}.</p>
 *
 * <p>Nothing in a token is ever interpreted as an index by this class. Indices are a selector-grammar concept;
 * the compiled-program side of a pointer lives in {@code PathProgram}, which applies its own token rules when
 * a pointer is compiled as a selector.</p>
 */
public final class Locator {

    /**
     * The separator between reference tokens in a locator.
     */
    public static final String SEPARATOR = "/";

    private Locator() {
    }

    /**
     * Escapes one raw reference token the way RFC 6901 requires: {@code ~} becomes {@code ~0} and {@code /}
     * becomes {@code ~1}. Every other character, including control characters, passes through unmodified.
     *
     * @param token the raw token
     * @return the escaped token, safe to embed between {@link #SEPARATOR}s
     */
    public static String escape(String token) {
        StringBuilder sb = null;
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            if (c == '~' || c == '/') {
                if (sb == null) {
                    sb = new StringBuilder(token.length() + 8);
                    sb.append(token, 0, i);
                }
                if (c == '~') {
                    sb.append("~0");
                }
                else {
                    sb.append("~1");
                }
            }
            else if (sb != null) {
                sb.append(c);
            }
        }
        return sb == null ? token : sb.toString();
    }

    /**
     * Builds the RFC 6901 locator for the given raw tokens.
     *
     * @param tokens the raw, unescaped tokens — a record field / map key name, or an array index in decimal
     * @return the locator; {@code ""} for an empty token list (the root)
     */
    public static String build(List<String> tokens) {
        if (tokens.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (String token : tokens) {
            if (token == null) {
                throw new NullPointerException("token");
            }
            sb.append('/').append(escape(token));
        }
        return sb.toString();
    }

    /**
     * Parses an RFC 6901 locator into its raw, unescaped tokens.
     *
     * @param pointer the locator — empty (the root) or starting with {@code /}
     * @return the raw tokens; empty for {@code ""}
     * @throws LocatorException if the pointer is not empty and does not start with {@code /}, or if a
     *         {@code ~} escape is not followed by {@code 0} or {@code 1}
     */
    public static List<String> parse(String pointer) {
        if (pointer.isEmpty()) {
            return List.of();
        }
        if (pointer.charAt(0) != '/') {
            throw new LocatorException(pointer, 0, "locator must be empty or start with '/'");
        }
        List<String> tokens = new ArrayList<>();
        int segmentStart = 1;
        for (int i = 1; i < pointer.length(); i++) {
            if (pointer.charAt(i) == '/') {
                tokens.add(unescapeToken(pointer, segmentStart, i));
                segmentStart = i + 1;
            }
        }
        tokens.add(unescapeToken(pointer, segmentStart, pointer.length()));
        return List.copyOf(tokens);
    }

    /**
     * Unescapes the {@code [from, to)} span of a raw pointer into its raw token — {@code ~0} → {@code ~},
     * {@code ~1} → {@code /}; everything else passes through, including control characters.
     *
     * @throws LocatorException if a {@code ~} escape is not followed by {@code 0} or {@code 1}
     */
    static String unescapeToken(String pointer, int from, int to) {
        int tilde = indexOf(pointer, '~', from, to);
        if (tilde < 0) {
            return pointer.substring(from, to);
        }
        StringBuilder sb = new StringBuilder(to - from + 8);
        sb.append(pointer, from, tilde);
        int i = tilde;
        while (i < to) {
            char c = pointer.charAt(i);
            if (c != '~') {
                sb.append(c);
                i++;
                continue;
            }
            if (i + 1 >= to) {
                throw new LocatorException(pointer, i, "'~' must be followed by '0' or '1'");
            }
            char next = pointer.charAt(i + 1);
            switch (next) {
                case '0':
                    sb.append('~');
                    break;
                case '1':
                    sb.append('/');
                    break;
                default:
                    throw new LocatorException(pointer, i, "'~' must be followed by '0' or '1'");
            }
            i += 2;
        }
        return sb.toString();
    }

    private static int indexOf(String s, char target, int from, int to) {
        for (int i = from; i < to; i++) {
            if (s.charAt(i) == target) {
                return i;
            }
        }
        return -1;
    }
}
