/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;

/**
 * Test fixture tree type with an arbitrary token, for exercising token-selection failures with
 * classpath-loadable (case-differing but unique) tokens.
 */
record FixtureTreeType(String name) implements TreeType {}
