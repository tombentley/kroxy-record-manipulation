/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.concurrent.CompletableFuture;

import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;

/**
 * A step implementation written purely against this SPI, discovered by the ServiceLoader wiring test.
 * Not a real plugin.
 */
public final class TestKeepStep implements RecordTransformService<TestKeepStep.Config> {

    /**
     * Configuration for the test step.
     *
     * @param name a name to echo back, so tests can tell instances apart
     */
    public record Config(String name) {}

    /**
     * Public no-arg constructor, required for {@code ServiceLoader} discovery.
     */
    public TestKeepStep() {
        // no configuration
    }

    @Override
    public RecordTransform configure(Config config, TransformInitializationContext context) {
        return input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
    }
}
