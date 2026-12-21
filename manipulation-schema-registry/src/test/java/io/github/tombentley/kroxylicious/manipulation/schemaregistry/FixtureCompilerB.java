/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;

/**
 * Test fixture compiler, deliberately a different class from {@link FixtureCompiler} with the same
 * {@code (AVRO, avro-generic)} capability — the duplicate-capability startup failure the factory must raise.
 */
class FixtureCompilerB extends FixtureCompiler {

    FixtureCompilerB(String rawSchemaType, TreeType treeType) {
        super(rawSchemaType, treeType);
    }
}
