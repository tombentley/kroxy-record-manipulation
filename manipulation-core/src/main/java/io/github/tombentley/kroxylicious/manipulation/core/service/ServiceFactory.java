/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.service;

/**
 * Plugin interface for named services shared by the Record Manipulation filter's plugins: objects with a
 * startup configuration, created when the filter starts and closed with it (for example a schema registry
 * client). A service is registered by implementation name in the filter's {@code services} configuration and
 * referred to by plugins through the initialization context.
 *
 * <p>Implementations are plugins: they are annotated with {@code @Plugin} naming the
 * {@link #create(Object, ServiceInitializationContext) create} config's type, and discovered through the
 * plugin framework's service loading.</p>
 *
 * @param <C> the type of configuration consumed by {@link #create(Object, ServiceInitializationContext) create},
 *            declared by the implementation's {@code @Plugin} annotation
 * @param <S> the type of service created
 */
public interface ServiceFactory<C, S extends AutoCloseable> {

    /**
     * Creates the service from its configuration. Called once at startup, on the startup thread; a RuntimeException
     * fails startup rather than running misconfigured.
     *
     * @param config the service's configuration; plugin-specific
     * @param context the initialization context — valid only for the duration of this call, on the startup
     *        thread; must not be retained
     * @return the service instance, closed by the filter at shutdown
     */
    S create(C config, ServiceInitializationContext context);
}
