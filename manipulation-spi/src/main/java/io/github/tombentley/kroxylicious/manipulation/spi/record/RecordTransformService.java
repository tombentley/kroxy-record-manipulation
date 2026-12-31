/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

/**
 * The factory for a step. One service instance is configured per configured step, once, at startup; the
 * configured {@link RecordTransform} is then applied to every record.
 *
 * <p>Everything expensive — compiling expressions, fetching schemas or keys, opening connections — belongs in
 * {@link #configure}, not in the transform. {@code configure} is called on the startup thread; failure there
 * fails startup, which is the right time to discover a bad configuration.</p>
 *
 * @param <C> the configuration type this step is bound from; binding is handled by the calling framework
 */
public interface RecordTransformService<C> {

    /**
     * Configures this step from its configuration.
     * @param config the step's configuration, or null when its configuration block is absent — a step whose keys
     *               are all optional treats null as its default configuration; a step with required keys rejects
     *               null at startup
     * @param context supplies the services and plugins declared alongside the steps (never null)
     * @return the transform to apply to each record (never null)
     * @throws PluginConfigurationException if the configuration is invalid or a required service or plugin
     *         cannot be resolved; fail startup fast rather than run misconfigured
     */
    RecordTransform configure(C config, RecordInitializationContext context) throws PluginConfigurationException;

    /**
     * Called at shutdown with a transform previously created by {@link #configure}. The default implementation
     * does nothing. After {@code close} returns, the given transform is never invoked again.
     * @param created the transform created by {@link #configure} (never null)
     */
    default void close(RecordTransform created) {
        // default: nothing to release
    }
}
