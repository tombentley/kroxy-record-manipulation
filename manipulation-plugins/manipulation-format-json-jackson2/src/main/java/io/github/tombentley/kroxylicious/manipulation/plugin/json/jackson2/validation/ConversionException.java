/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

/**
 * An internal conversion failure: a node has no lossless {@code CheckValue} representation (a negative
 * {@code BigIntegerNode} beyond int64, a {@code BigIntegerNode} beyond uint64, or a node outside the matrix
 * such as a programmatically-constructed {@code POJONode}). Carries the node class only — never the value.
 */
final class ConversionException extends RuntimeException {

    private final String nodeClass;

    ConversionException(String nodeClass) {
        super("position of node class " + nodeClass + " cannot be represented as a check value");
        this.nodeClass = nodeClass;
    }

    String nodeClass() {
        return nodeClass;
    }
}
