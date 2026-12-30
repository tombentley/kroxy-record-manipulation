/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.util.concurrent.CompletableFuture;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;

/**
 * A payload-scope step that changes nothing: the very payload it received is returned, reference-identical.
 * Used to prove that a no-change payload-scope step preserves the pristine splice path. Takes no configuration.
 */
@Plugin(configType = EchoPayload.Config.class)
public final class EchoPayload implements PayloadTransformService<EchoPayload.Config> {

    /**
     * Configuration for the plugin; it takes none.
     */
    public record Config() {}

    /**
     * Creates the plugin.
     * <p>A null configuration is accepted and equivalent to the empty configuration; this plugin takes none,
     * so an absent {@code config:} mapping is all a caller needs to write.</p>
     */
    public EchoPayload() {
        // created by the plugin framework
    }

    @Override
    public io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform configure(Config config,
                                                                                                  PayloadInitializationContext context) {
        return (member, context1) -> CompletableFuture.completedFuture(Result.value(member));
    }
}
