/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

/**
 * A selector string that is not a valid selector or pointer. Thrown by {@link PathProgram#compile(String)}
 * before any record is processed — never per record.
 *
 * <p>The message names the offset of the offending character and the reason it was rejected, so a Proxy User
 * fixing a configuration entry knows exactly where and why.</p>
 */
public class PathCompileException extends PathSelectionException {

    private final String source;
    private final int offset;
    private final String reason;

    /**
     * Creates the exception.
     *
     * @param source the selector string that was compiled
     * @param offset 0-based character offset into {@code source} at which the problem was found
     * @param reason what was wrong, in a few words
     */
    public PathCompileException(String source, int offset, String reason) {
        super(reason + " at offset " + offset + " in selector \"" + source + "\"");
        this.source = source;
        this.offset = offset;
        this.reason = reason;
    }

    /**
     * The selector string that failed to compile.
     *
     * @return the offending configuration text, unmodified
     */
    public String source() {
        return source;
    }

    /**
     * 0-based character offset into {@link #source()} at which the problem was found.
     *
     * @return the offending offset; {@code 0} for an empty selector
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
