/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;

/**
 * Test fixture compiler, deliberately a different class from {@link FixtureCompiler} so two flavors of one raw
 * type can be loaded side by side — the resolver de-duplicates by class.
 */
class FixtureCompilerB extends FixtureCompiler {

    FixtureCompilerB(String rawSchemaType, TreeType treeType) {
        super(rawSchemaType, treeType);
    }

    FixtureCompilerB(String rawSchemaType, TreeType treeType, Outcome outcome) {
        super(rawSchemaType, treeType, outcome);
    }
}
