/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

/**
 * A string that is not a valid RFC 6901 JSON Pointer. Thrown by {@link Locator#parse(String)}.
 */
public class LocatorException extends PathSelectionException {

    private final String pointer;
    private final int offset;
    private final String reason;

    /**
     * Creates the exception.
     *
     * @param pointer the locator string that was parsed
     * @param offset 0-based character offset into {@code pointer} at which the problem was found
     * @param reason what was wrong, in a few words
     */
    public LocatorException(String pointer, int offset, String reason) {
        super(reason + " at offset " + offset + " in locator \"" + pointer + "\"");
        this.pointer = pointer;
        this.offset = offset;
        this.reason = reason;
    }

    /**
     * The locator string that failed to parse.
     *
     * @return the offending text, unmodified
     */
    public String pointer() {
        return pointer;
    }

    /**
     * 0-based character offset into {@link #pointer()} at which the problem was found.
     *
     * @return the offending offset
     */
    public int offset() {
        return offset;
    }

    /**
     * What was wrong, in a few words.
     *
     * @return the reason for the failure
     */
    public String reason() {
        return reason;
    }
}
