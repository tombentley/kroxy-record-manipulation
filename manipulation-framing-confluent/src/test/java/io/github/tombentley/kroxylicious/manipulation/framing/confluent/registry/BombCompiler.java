/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

/**
 * A test compiler for the {@code BOMB} schema type: simulates a compiler that dies on hostile input. The
 * schema text selects the failure mode: {@code STACK_OVERFLOW} throws {@link StackOverflowError} (as a
 * deeply nested JSON schema does in the networknt compiler), anything else throws {@link RuntimeException}.
 */
public final class BombCompiler implements SchemaCompiler {
    @Override
    public String rawSchemaType() {
        return "BOMB";
    }

    @Override
    public Object compile(int schemaId, String schemaText) {
        if (schemaText.contains("STACK_OVERFLOW")) {
            throw new StackOverflowError("schema too deep");
        }
        throw new IllegalStateException("synthetic compiler failure for schema id " + schemaId);
    }
}
