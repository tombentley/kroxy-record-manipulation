/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.schema;

import java.util.Objects;
import java.util.Set;

import io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId;

/**
 * A test fixture compiler: configurable raw type and tree type; its artifact is a marker string.
 */
class FixtureCompiler implements SchemaCompiler {

    private final String rawSchemaType;
    private final TreeType treeType;

    FixtureCompiler(String rawSchemaType, TreeType treeType) {
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        this.treeType = Objects.requireNonNull(treeType, "treeType");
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
        return Set.of("fixture.limit");
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        return "compiled:" + key.toString() + ":" + rawSchemaType + ":" + treeType.name();
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        return new FixtureInitialization(String.valueOf(boundConfig));
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        if (!(initialization instanceof FixtureInitialization fixture)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        return new FixtureCompiler(rawSchemaType + "-wired:" + fixture.config(), treeType);
    }

    record FixtureInitialization(String config) implements CompilerInitialization {}
}
