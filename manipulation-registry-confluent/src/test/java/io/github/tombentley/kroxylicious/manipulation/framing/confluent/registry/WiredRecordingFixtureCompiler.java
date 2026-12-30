/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;

/**
 * The instance {@link RecordingFixtureCompiler#create} produces — a distinct class so a test can tell the
 * wired instance (the one resolved and retained) apart from the enumerated singleton in the startup log.
 */
final class WiredRecordingFixtureCompiler extends RecordingFixtureCompiler {

    WiredRecordingFixtureCompiler(String rawSchemaType, TreeType treeType) {
        super(rawSchemaType, treeType);
    }
}
