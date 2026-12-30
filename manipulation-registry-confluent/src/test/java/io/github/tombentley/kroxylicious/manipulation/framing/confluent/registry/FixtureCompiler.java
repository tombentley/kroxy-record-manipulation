/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

/**
 * A test fixture compiler: configurable raw type, tree type and outcome; its artifact is a marker string.
 * Counts compilations so tests can pin "compiled once at fetch time".
 */
class FixtureCompiler implements SchemaCompiler {

    enum Outcome {
        /** Compiles, returning a marker artifact string. */
        OK,
        /** Dies with a {@link RuntimeException}, as a broken compiler might. */
        FAIL_RUNTIME,
        /** Dies with a {@link StackOverflowError}, as a deeply nested document drives the real compilers. */
        FAIL_STACK_OVERFLOW,
        /** Violates the contract (a null artifact); the client records it as a failure like any other. */
        RETURN_NULL
    }

    private final String rawSchemaType;
    private final TreeType treeType;
    private final Outcome outcome;
    private final AtomicInteger compileCalls = new AtomicInteger();

    FixtureCompiler(String rawSchemaType, TreeType treeType) {
        this(rawSchemaType, treeType, Outcome.OK);
    }

    FixtureCompiler(String rawSchemaType, TreeType treeType, Outcome outcome) {
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        this.treeType = Objects.requireNonNull(treeType, "treeType");
        this.outcome = Objects.requireNonNull(outcome, "outcome");
    }

    @Override
    public String rawSchemaType() {
        return rawSchemaType;
    }

    @Override
    public TreeType treeType() {
        return treeType;
    }

    @Override
    public Set<String> formatLimitKeys() {
        return Set.of();
    }

    int compileCalls() {
        return compileCalls.get();
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        compileCalls.incrementAndGet();
        return switch (outcome) {
            case OK -> "artifact:" + rawSchemaType + ":" + treeType.name();
            case FAIL_RUNTIME -> throw new IllegalStateException("synthetic compiler failure for schema " + key.toString());
            case FAIL_STACK_OVERFLOW -> throw new StackOverflowError("synthetic stack overflow for schema " + key.toString());
            case RETURN_NULL -> null;
        };
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        return new FixtureInitialization();
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        if (!(initialization instanceof FixtureInitialization)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        return this;
    }

    private record FixtureInitialization() implements CompilerInitialization {}
}
