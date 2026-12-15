/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.Map;
import java.util.Objects;

import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

/**
 * The context a configured step (or a payload-scope plugin nested in a step) uses to reach the plugins and named
 * services declared alongside the steps. Plugin resolution is delegated to the proxy; named services are the
 * instances this filter created at startup, looked up by name.
 */
final class PluginInitializationContext implements TransformInitializationContext, PayloadInitializationContext {

    private final FilterFactoryContext context;
    private final Map<String, AutoCloseable> services;

    PluginInitializationContext(FilterFactoryContext context, Map<String, AutoCloseable> services) {
        this.context = Objects.requireNonNull(context, "context must not be null");
        this.services = Objects.requireNonNull(services, "services must not be null");
    }

    @Override
    public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
        return context.pluginInstance(pluginClass, implementationName);
    }

    @Override
    public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
        AutoCloseable service = services.get(instanceName);
        if (service == null) {
            throw new PluginConfigurationException(
                    "No service named '" + instanceName + "' is declared; declare it under 'services' in the filter configuration");
        }
        try {
            return serviceClass.cast(service);
        }
        catch (ClassCastException e) {
            throw new PluginConfigurationException(
                    "Service '" + instanceName + "' is a " + service.getClass().getName() + ", which is not a " + serviceClass.getName(), e);
        }
    }
}
