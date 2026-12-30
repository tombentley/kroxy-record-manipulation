/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.io.Serializable;
import java.util.Objects;

/**
 * One problem found with a member's payload, carried by {@link Result.Problems}. A problem is data, not an
 * exception: it travels on the result channel so the pipeline can attribute it to the producing stage, bound
 * it, and report it.
 *
 * <p>The components are: a machine-usable {@code code} (a token for logs and attribution, never a metrics
 * label), a {@code locator} pinning where in the payload the problem is (RFC 6901 for JSON, {@code /} for
 * Avro — opaque to the engine), and a human-legible {@code message}.</p>
 *
 * <p>Components are bounded and escaped at construction: nulls are rejected; control characters (including
 * CR and LF) are escaped as a backslash-u-hex sequence (lowercase hex); each component is truncated to
 * 64 / 256 / 512 UTF-16 units (code / locator / message) with a trailing {@code …} when it overruns. An
 * escaped component is never cut inside an escape sequence or a surrogate pair.</p>
 *
 * <p>Bounded and escaped, but not redacted: a problem may embed payload-derived content, and that content
 * reaches logs and {@code recordErrors} as bounded and escaped here — including inside the {@code message}.
 * Callers must treat every component as potentially sensitive, exactly as before; the bounds cap what a
 * sink may emit, they do not sanitise it into safety.</p>
 *
 * <p>This type bounds the size of each problem, not the number of problems: the count is the caller's
 * decision (see {@link ParseOptions#maxProblems()}), and {@link Result.Problems} applies an absolute
 * ceiling to the retained list.</p>
 *
 * <p>Serializable so that exceptions carrying a problem list ({@code SchemaConformanceException}) survive
 * serialisation honestly; deserialisation re-runs this constructor, so the bounds re-apply.</p>
 */
public record ValidationProblem(String code, String locator, String message) implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final int CODE_LIMIT = 64;
    private static final int LOCATOR_LIMIT = 256;
    private static final int MESSAGE_LIMIT = 512;

    /**
     * Rejects nulls; escapes control characters; truncates each component to its bound.
     * @param code a machine-usable problem code (never null)
     * @param locator where in the payload the problem is (never null; opaque to the engine)
     * @param message a human-legible description (never null)
     */
    public ValidationProblem {
        Objects.requireNonNull(code, "code must not be null");
        Objects.requireNonNull(locator, "locator must not be null");
        Objects.requireNonNull(message, "message must not be null");
        code = bound(code, CODE_LIMIT);
        locator = bound(locator, LOCATOR_LIMIT);
        message = bound(message, MESSAGE_LIMIT);
    }

    private static String bound(String raw, int max) {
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
        // An escape sequence this class produces is six units; never cut inside one.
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
                // ISO control code points are all <= U+009F, so four lowercase hex digits always suffice.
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
