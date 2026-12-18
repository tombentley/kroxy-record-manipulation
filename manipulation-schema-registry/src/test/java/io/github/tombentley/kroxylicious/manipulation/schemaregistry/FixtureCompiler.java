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

/**
 * Test fixture compiler: a fixed {@code (AVRO, avro-generic)} capability. Used to pin the factory's
 * enumeration behaviour — de-duplication by class, resolution through the context, startup failure on a
 * duplicate capability.
 */
class FixtureCompiler implements SchemaCompiler {

    private final String rawSchemaType;
    private final TreeType treeType;

    FixtureCompiler(String rawSchemaType, TreeType treeType) {
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType);
        this.treeType = Objects.requireNonNull(treeType);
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

    @Override
    public Object compile(SchemaId key, String schemaText) {
        return "artifact:" + rawSchemaType + ":" + treeType.name();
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
