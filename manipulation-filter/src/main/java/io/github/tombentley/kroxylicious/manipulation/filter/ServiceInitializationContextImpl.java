/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.Objects;
import java.util.Set;

import io.kroxylicious.proxy.filter.FilterFactoryContext;

import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceInitializationContext;

/**
 * The {@link ServiceInitializationContext} a named service receives while it is being created. Delegates
 * plugin discovery, instance creation and name resolution to the proxy's {@link FilterFactoryContext} —
 * discovery, class loading and ambiguous-name handling stay the runtime's. Valid only for the duration of
 * {@code create}, on the startup thread; services must not retain it.
 */
final class ServiceInitializationContextImpl implements ServiceInitializationContext {

    private final FilterFactoryContext context;

    ServiceInitializationContextImpl(FilterFactoryContext context) {
        this.context = Objects.requireNonNull(context, "context must not be null");
    }

    @Override
    public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
        return context.pluginInstance(pluginClass, implementationName);
    }

    @Override
    public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
        return context.pluginImplementationNames(pluginClass);
    }
}
