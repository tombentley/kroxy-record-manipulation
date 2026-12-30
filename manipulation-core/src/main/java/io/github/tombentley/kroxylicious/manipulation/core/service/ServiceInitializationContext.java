/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.service;

import java.util.Set;

/**
 * A context for a named service to reach the proxy runtime's plugin registry while the service is being
 * created. Passed to {@link ServiceFactory#create(Object, ServiceInitializationContext) create}; valid only
 * during that call, on the startup thread — do not retain it, and do not use it from any other thread.
 *
 * <p>A service is not a step: there is no {@code serviceClient} here, and no access to anything beyond the
 * plugin registry the runtime has already discovered.</p>
 *
 * <p>Instance creation is service-loader singleton based and binds nothing: {@link #pluginInstance} returns
 * the runtime-registry instance, typically a shared, configuration-free provider singleton — never a fresh,
 * configured instance. There is no per-class binding step for a plugin discovered by enumeration: any
 * configuration such a plugin receives flows from a YAML declaring site — for an enumerated plugin, the
 * enumerator's own configuration, bound there by the proxy's config parser — and never from the registry.
 * The registry binds nothing and binds it at no time.</p>
 *
 * <p>Unknown names fail with an unchecked exception; the type is unspecified.</p>
 */
public interface ServiceInitializationContext {

    /**
     * Gets the plugin instance registered under the given implementation name — the runtime-registry
     * instance, typically a shared, configuration-free provider singleton discovered by the proxy's plugin
     * framework. Nothing is bound into the returned instance by this call; configuration, if the plugin takes
     * any, flows from a YAML declaring site (see the interface documentation).
     * @param <P> the plugin type
     * @param pluginClass the plugin type
     * @param implementationName the plugin implementation name
     * @return the plugin instance from the runtime registry
     */
    <P> P pluginInstance(Class<P> pluginClass, String implementationName);

    /**
     * Lists the implementation names registered for the plugin type. A class may appear under more than one
     * name (simple and fully qualified); callers that enumerate de-duplicate by {@code Class}.
     * @param <P> the plugin type
     * @param pluginClass the plugin type
     * @return the names registered for the given plugin type; empty when none are registered
     */
    <P> Set<String> pluginImplementationNames(Class<P> pluginClass);
}
