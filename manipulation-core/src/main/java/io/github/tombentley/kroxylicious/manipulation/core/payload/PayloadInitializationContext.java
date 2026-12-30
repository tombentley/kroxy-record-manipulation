/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

/**
 * A context for a payload-scope step to obtain references to services and plugins declared alongside the steps.
 *
 * <p>The caller of {@link #serviceClient(Class, String)} is simply using a service which is owned by something
 * else: the service is shared, its lifecycle is managed by its owner, and the caller must not close it or
 * otherwise take ownership of it.</p>
 *
 * <p>In contrast, the caller of {@link #pluginInstance(Class, String)} is responsible for managing the
 * lifecycle of the returned plugin: if the plugin has a close method then it is the caller's job to arrange
 * that it is called at the appropriate time.</p>
 *
 * <p>Unknown names fail with an unchecked exception; the type is unspecified.</p>
 */
public interface PayloadInitializationContext {

    /**
     * Gets a plugin instance for the given plugin type and name. The caller owns the returned instance and
     * is responsible for its lifecycle.
     * @param <P> the plugin type
     * @param pluginClass the plugin type
     * @param implementationName the plugin implementation name
     * @return the plugin instance
     */
    <P> P pluginInstance(Class<P> pluginClass, String implementationName);

    /**
     * Gets a service instance for the given type and name. The caller does not own the returned instance;
     * its lifecycle is managed by its owner.
     * @param <S> the service type
     * @param serviceClass the service type
     * @param instanceName the name of the service instance
     * @return the service instance
     */
    <S> S serviceClient(Class<S> serviceClass, String instanceName);
}
