/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link PayloadInitializationContext}: a map-backed implementation of the context, and the
 * behaviour a caller may rely on (lookup by name, unchecked failure for unknown names).
 */
class PayloadInitializationContextTest {

    private interface GreetingService {
        String greet();
    }

    private static final GreetingService HELLO = () -> "hello";

    private static PayloadInitializationContext contextBackedBy(Map<String, Object> services,
                                                                Map<String, Object> plugins) {
        return new PayloadInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                Object plugin = plugins.get(implementationName);
                if (plugin == null) {
                    throw new IllegalStateException("unknown plugin: " + implementationName);
                }
                return (P) plugin;
            }

            @Override
            @SuppressWarnings("unchecked")
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                Object service = services.get(instanceName);
                if (service == null) {
                    throw new IllegalStateException("unknown service: " + instanceName);
                }
                if (!serviceClass.isInstance(service)) {
                    throw new IllegalStateException(
                            "service " + instanceName + " is not a " + serviceClass.getSimpleName());
                }
                return (S) service;
            }
        };
    }

    @Test
    void serviceClientReturnsTheNamedService() {
        PayloadInitializationContext context = contextBackedBy(Map.of("greeter", HELLO), Map.of());
        assertThat(context.serviceClient(GreetingService.class, "greeter").greet()).isEqualTo("hello");
    }

    @Test
    void pluginInstanceReturnsTheNamedPlugin() {
        PayloadInitializationContext context = contextBackedBy(Map.of(), Map.of("greeter", HELLO));
        assertThat(context.pluginInstance(GreetingService.class, "greeter").greet()).isEqualTo("hello");
    }

    @Test
    void unknownServiceNameFailsUnchecked() {
        PayloadInitializationContext context = contextBackedBy(Map.of(), Map.of());
        assertThatThrownBy(() -> context.serviceClient(GreetingService.class, "nowhere"))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void unknownPluginNameFailsUnchecked() {
        PayloadInitializationContext context = contextBackedBy(Map.of(), Map.of());
        assertThatThrownBy(() -> context.pluginInstance(GreetingService.class, "nowhere"))
                .isInstanceOf(RuntimeException.class);
    }
}
