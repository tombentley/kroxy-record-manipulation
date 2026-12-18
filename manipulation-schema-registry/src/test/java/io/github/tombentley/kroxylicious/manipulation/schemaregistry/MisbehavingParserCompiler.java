/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.Objects;
import java.util.Set;

import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

/**
 * Test fixture compiler whose artifact is a parser that misbehaves in a fixed way: it throws (a
 * {@code RuntimeException} or a {@code StackOverflowError}) or violates the parser contract by returning
 * {@code Result.Clear}. Used to pin the failure mapping that turns a throwing or contract-violating artifact
 * into a permanent, statically-messaged failure.
 */
final class MisbehavingParserCompiler implements SchemaCompiler {

    private final Misbehaviour misbehaviour;

    enum Misbehaviour {
        RUNTIME_EXCEPTION,
        STACK_OVERFLOW,
        RETURNS_CLEAR
    }

    MisbehavingParserCompiler(Misbehaviour misbehaviour) {
        this.misbehaviour = Objects.requireNonNull(misbehaviour);
    }

    @Override
    public String rawSchemaType() {
        return "AVRO";
    }

    @Override
    public TreeType treeType() {
        return TreeType.AvroGeneric.INSTANCE;
    }

    @Override
    public Set<String> formatLimitKeys() {
        return Set.of("avro.maxDeclaredItems", "avro.preFlightWalk");
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        return (PayloadParser<Object>) (buffer, options) -> switch (misbehaviour) {
            case RUNTIME_EXCEPTION -> throw new IllegalStateException("boom-" + key.describe());
            case STACK_OVERFLOW -> throw new StackOverflowError("boom-" + key.describe());
            case RETURNS_CLEAR -> Result.clear();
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
