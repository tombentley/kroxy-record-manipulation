/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

/**
 * Base class for every failure raised by this package. Unchecked: a malformed selector or locator is a
 * configuration error discovered at startup, and plugins wrap it in their own configuration-exception type
 * naming the entry index that failed — callers must not be forced to declare it.
 */
public class PathSelectionException extends RuntimeException {

    /**
     * Creates the exception.
     *
     * @param message the detail message; must name the offending offset or limit where one exists
     */
    public PathSelectionException(String message) {
        super(message);
    }
}
