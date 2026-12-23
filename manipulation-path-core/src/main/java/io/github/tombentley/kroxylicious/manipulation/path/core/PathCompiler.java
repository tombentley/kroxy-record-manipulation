/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

import java.util.ArrayList;
import java.util.List;

/**
 * The hand-rolled parser for the selector grammar — no regular expressions, ever. Runs in two modes:
 * <ul>
 *   <li>selector mode — the input starts with {@code $}: whitespace is insignificant and the grammar is
 *       whitespace-tolerant everywhere;</li>
 *   <li>pointer mode — the input starts with {@code /}: it is raw RFC 6901 text (whitespace significant),
 *       and each token is classified — a canonical decimal is an index, anything else a name.</li>
 * </ul>
 * The empty string is always rejected. {@code #} is rejected anywhere in the input, in both modes — the
 * {@code #number} family is reserved in this version.
 */
final class PathCompiler {

    private PathCompiler() {
    }

    /**
     * Compiles {@code source} into a {@link PathProgram}.
     *
     * @param source the selector, or an RFC 6901 pointer naming the positions it names
     * @return the compiled program; never null
     * @throws PathCompileException if the input is not valid in either mode
     */
    static PathProgram compile(String source) {
        for (int i = 0; i < source.length(); i++) {
            if (source.charAt(i) == '#') {
                throw new PathCompileException(source, i, "'#' is reserved for field-number segments and is rejected"
                        + " in this version");
            }
        }
        if (source.startsWith("/")) {
            return compilePointer(source);
        }
        return new Parser(source).compileSelector();
    }

    /**
     * Emits the canonical selector for the given segments. The output always compiles to the same segments.
     */
    static String emit(List<Segment> segments) {
        if (segments.isEmpty()) {
            return "$";
        }
        StringBuilder sb = new StringBuilder("$");
        for (Segment segment : segments) {
            boolean descendant = segment.axis() == Segment.Axis.DESCENDANT;
            String prefix = descendant ? ".." : ".";
            switch (segment.selector()) {
                case Selector.Name name -> {
                    if (isShorthandName(name.value())) {
                        sb.append(prefix).append(name.value());
                    }
                    else if (descendant) {
                        sb.append("..['").append(escapeBracketName(name.value())).append("']");
                    }
                    else {
                        sb.append("['").append(escapeBracketName(name.value())).append("']");
                    }
                }
                case Selector.Index index -> sb.append("[").append(index.index()).append("]");
                case Selector.Wildcard wildcard -> sb.append(descendant ? "..*" : ".*");
            }
        }
        return sb.toString();
    }

    private static PathProgram compilePointer(String source) {
        List<Segment> segments = new ArrayList<>();
        int tokenStart = 1;
        for (int i = 1; i <= source.length(); i++) {
            if (i == source.length() || source.charAt(i) == '/') {
                String token = Locator.unescapeToken(source, tokenStart, i);
                segments.add(pointerSegment(source, token, tokenStart));
                tokenStart = i + 1;
            }
        }
        return PathProgram.of(source, segments);
    }

    private static Segment pointerSegment(String source, String token, int offset) {
        boolean canonical = !token.isEmpty() && isAsciiDigits(token) && token.charAt(0) != '0';
        boolean zero = "0".equals(token);
        if (canonical || zero) {
            try {
                return new Segment(Segment.Axis.CHILD, new Selector.Index(Integer.parseInt(token)));
            }
            catch (NumberFormatException e) {
                throw new PathCompileException(source, offset, "index out of range");
            }
        }
        if (!token.isEmpty() && isAsciiDigits(token)) {
            throw new PathCompileException(source, offset, "index must not have leading zeros");
        }
        return new Segment(Segment.Axis.CHILD, new Selector.Name(token));
    }

    private static boolean isAsciiDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return !s.isEmpty();
    }

    /**
     * True when {@code value} can be written bare after a {@code .} without ambiguity.
     */
    static boolean isShorthandName(String value) {
        if (value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            if (!isShorthandNameChar(value.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isShorthandNameChar(char c) {
        if (c <= 0x20 || c == 0x7F) {
            return false;
        }
        return switch (c) {
            case '.', '[', ']', '\'', '*', '#' -> false;
            default -> true;
        };
    }

    private static String escapeBracketName(String value) {
        StringBuilder sb = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\'' -> sb.append("\\'");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String printable(char c) {
        if (c < 0x20 || c == 0x7F) {
            return String.format("U+%04X", (int) c);
        }
        return Character.toString(c);
    }

    private static final class Parser {
        private final String source;
        private int pos;

        private Parser(String source) {
            this.source = source;
        }

        private PathProgram compileSelector() {
            skipWs();
            if (pos >= source.length()) {
                throw new PathCompileException(source, 0, "empty selector");
            }
            if (source.charAt(pos) != '$') {
                throw new PathCompileException(source, pos, "selector must start with '$'");
            }
            pos++;
            List<Segment> segments = new ArrayList<>();
            while (true) {
                skipWs();
                if (pos >= source.length()) {
                    break;
                }
                switch (source.charAt(pos)) {
                    case '.':
                        segments.add(parseAfterDot());
                        break;
                    case '[':
                        segments.add(parseBracket(Segment.Axis.CHILD));
                        break;
                    default:
                        throw new PathCompileException(source, pos,
                                "unexpected character '" + printable(source.charAt(pos)) + "'");
                }
            }
            return PathProgram.of(source, segments);
        }

        private Segment parseAfterDot() {
            pos++;
            skipWs();
            if (pos < source.length() && source.charAt(pos) == '.') {
                pos++;
                skipWs();
                return parseNameWildcardOrQuotedName(Segment.Axis.DESCENDANT);
            }
            return parseNameWildcard(Segment.Axis.CHILD, "after '.'");
        }

        private Segment parseNameWildcardOrQuotedName(Segment.Axis axis) {
            skipWs();
            if (pos < source.length() && source.charAt(pos) == '[') {
                return parseBracket(axis);
            }
            return parseNameWildcard(axis, "after '..'");
        }

        private Segment parseNameWildcard(Segment.Axis axis, String where) {
            if (pos >= source.length()) {
                throw new PathCompileException(source, pos, "expected a name or '*' " + where);
            }
            char c = source.charAt(pos);
            if (c == '*') {
                pos++;
                return new Segment(axis, new Selector.Wildcard());
            }
            if (!isShorthandNameChar(c)) {
                throw new PathCompileException(source, pos,
                        "expected a name or '*' " + where + ", found '" + printable(c) + "'");
            }
            int start = pos;
            while (pos < source.length() && isShorthandNameChar(source.charAt(pos))) {
                pos++;
            }
            return new Segment(axis, new Selector.Name(source.substring(start, pos)));
        }

        private Segment parseBracket(Segment.Axis axis) {
            pos++;
            skipWs();
            if (pos >= source.length()) {
                throw new PathCompileException(source, pos, "expected a subscript, found end of input");
            }
            char c = source.charAt(pos);
            Segment segment;
            if (axis == Segment.Axis.DESCENDANT) {
                if (c != '\'') {
                    throw new PathCompileException(source, pos, "deep scan expects a name or '*' after '..'");
                }
                segment = new Segment(axis, new Selector.Name(parseQuotedName()));
            }
            else if (c == '\'') {
                segment = new Segment(axis, new Selector.Name(parseQuotedName()));
            }
            else if (c == '*') {
                pos++;
                segment = new Segment(axis, new Selector.Wildcard());
            }
            else if (c == '-') {
                throw new PathCompileException(source, pos, "negative indices are not supported");
            }
            else if (c >= '0' && c <= '9') {
                segment = new Segment(axis, new Selector.Index(parseIndex()));
            }
            else {
                throw new PathCompileException(source, pos,
                        "expected a quoted name, '*' or an index in subscript, found '" + printable(c) + "'");
            }
            skipWs();
            if (pos >= source.length()) {
                throw new PathCompileException(source, pos, "expected ']', found end of input");
            }
            if (source.charAt(pos) != ']') {
                throw new PathCompileException(source, pos,
                        "expected ']', found '" + printable(source.charAt(pos)) + "'");
            }
            pos++;
            return segment;
        }

        private String parseQuotedName() {
            int stringStart = pos;
            pos++; // opening quote
            StringBuilder sb = new StringBuilder();
            while (true) {
                if (pos >= source.length()) {
                    throw new PathCompileException(source, stringStart, "unterminated string literal");
                }
                char c = source.charAt(pos);
                if (c == '\'') {
                    pos++;
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos + 1 >= source.length()) {
                        throw new PathCompileException(source, stringStart, "unterminated string literal");
                    }
                    char next = source.charAt(pos + 1);
                    switch (next) {
                        case '\'' -> sb.append('\'');
                        case '\\' -> sb.append('\\');
                        default -> throw new PathCompileException(source, pos,
                                "unsupported escape '\\" + printable(next) + "' (only \\' and \\\\ are supported)");
                    }
                    pos += 2;
                    continue;
                }
                sb.append(c);
                pos++;
            }
        }

        private int parseIndex() {
            int start = pos;
            while (pos < source.length()) {
                char c = source.charAt(pos);
                if (c < '0' || c > '9') {
                    break;
                }
                pos++;
            }
            String digits = source.substring(start, pos);
            if (digits.length() > 1 && digits.charAt(0) == '0') {
                throw new PathCompileException(source, start, "index must not have leading zeros");
            }
            try {
                return Integer.parseInt(digits);
            }
            catch (NumberFormatException e) {
                throw new PathCompileException(source, start, "index out of range");
            }
        }

        private void skipWs() {
            while (pos < source.length()) {
                char c = source.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                }
                else {
                    break;
                }
            }
        }
    }
}
