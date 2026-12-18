/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

/**
 * A second test fixture class with the same behaviour as {@link FixtureCompiler} — exists so tests can load
 * two distinct classes against one capability or one token.
 */
class FixtureCompilerB extends FixtureCompiler {

    FixtureCompilerB(String rawSchemaType, TreeType treeType) {
        super(rawSchemaType, treeType);
    }
}
