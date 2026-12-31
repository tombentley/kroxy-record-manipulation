/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

/**
 * The factory for a payload-scope step. One service instance is configured per configured step, once, at
 * startup; the configured {@link PayloadTransform} is then applied to every record member the step targets.
 *
 * <p>Everything expensive — compiling expressions, fetching schemas or keys, opening connections — belongs in
 * {@link #configure}, not in the transform. {@code configure} is called on the startup thread; failure there
 * fails startup, which is the right time to discover a bad configuration.</p>
 *
 * @param <C> the configuration type this step is bound from; binding is handled by the calling framework
 */
public interface PayloadTransformService<C> {

    /**
     * Configures this step from its configuration. Throws any unchecked exception to fail startup (bad
     * configuration, a service that cannot be resolved, a missing dependency); whether and how it is wrapped on
     * the way out is unspecified. Checked exceptions cannot be thrown, by design.
     * @param config the step's configuration, or null when its configuration block is absent — a step whose keys
     *               are all optional treats null as its default configuration; a step with required keys rejects
     *               null at startup
     * @param context supplies the services and plugins declared alongside the steps (never null)
     * @return the transform to apply to each targeted record member (never null)
     */
    PayloadTransform configure(C config, PayloadInitializationContext context);

    /**
     * Called at shutdown with a transform previously created by {@link #configure}. The default implementation
     * does nothing. After {@code close} returns, the given transform is never invoked again.
     * @param created the transform created by {@link #configure} (never null)
     */
    default void close(PayloadTransform created) {
        // default: nothing to release
    }
}
