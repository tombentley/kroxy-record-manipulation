/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

/**
 * Internal text bounding: control characters are escaped as a backslash-u-hex sequence (lowercase hex,
 * six UTF-16 units) and the result is truncated to a bound with a trailing {@code …}, never cutting inside
 * an escape sequence or a surrogate pair.
 *
 * <p>This is a deliberate, behaviour-matched copy of the {@code ValidationProblem} bounding rules from the
 * SPI (which are private there and may not grow a shared home in this release line). The two must never
 * diverge: a sink that escapes differently re-introduces the log-injection this class exists to prevent.</p>
 */
final class Bounds {

    private Bounds() {
    }

    static String bounded(String raw, int max) {
        String escaped = escape(raw);
        if (escaped.length() <= max) {
            return escaped;
        }
        int limit = max - 1; // room for the trailing ellipsis
        int cut = 0;
        while (cut < escaped.length()) {
            int next = unitEnd(escaped, cut);
            if (next > limit) {
                break;
            }
            cut = next;
        }
        return escaped.substring(0, cut) + "…";
    }

    private static int unitEnd(String escaped, int at) {
        if (escaped.charAt(at) == '\\' && at + 6 <= escaped.length()
                && escaped.charAt(at + 1) == 'u'
                && isHex4(escaped, at + 2)) {
            return at + 6;
        }
        int codePoint = escaped.codePointAt(at);
        return at + Character.charCount(codePoint);
    }

    private static boolean isHex4(String escaped, int at) {
        for (int i = at; i < at + 4; i++) {
            char c = escaped.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    private static String escape(String raw) {
        StringBuilder out = new StringBuilder(raw.length() + 16);
        for (int i = 0; i < raw.length();) {
            int codePoint = raw.codePointAt(i);
            if (Character.isISOControl(codePoint)) {
                out.append(String.format("\\u%04x", codePoint));
            }
            else {
                out.appendCodePoint(codePoint);
            }
            i += Character.charCount(codePoint);
        }
        return out.toString();
    }
}
