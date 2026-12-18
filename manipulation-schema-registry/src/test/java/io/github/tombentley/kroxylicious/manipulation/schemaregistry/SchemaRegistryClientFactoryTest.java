/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.net.URI;
import java.time.Duration;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

class SchemaRegistryClientFactoryTest {

    private static final URI DUMMY = URI.create("http://127.0.0.1:1");

    private final SchemaRegistryClientFactory factory = new SchemaRegistryClientFactory();

    /** Matches no plugins; the factory under test does not use the context. */
    private static final ServiceInitializationContext NO_PLUGINS = new ServiceInitializationContext() {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new IllegalStateException("no plugins registered: " + implementationName);
        }

        @Override
        public <P> java.util.Set<String> pluginImplementationNames(Class<P> pluginClass) {
            return java.util.Set.of();
        }
    };

    private SchemaRegistryClientFactory.Config config(String url) {
        return new SchemaRegistryClientFactory.Config(url, null, null, null, null);
    }

    @Test
    void defaultsAreApplied() {
        try (var client = factory.create(config(DUMMY.toString()), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void basePathPrefixIsAccepted() {
        try (var client = factory.create(config("http://127.0.0.1:1/apis/ccompat/v7"), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void rejectsUrlWithoutScheme() {
        Assertions.assertThatThrownBy(() -> factory.create(config("localhost:8081/schemas"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("http or https");
    }

    @Test
    void rejectsUrlWithoutHost() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http:///path/no-host"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("host");
    }

    @Test
    void rejectsBlankUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("   "), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("url");
    }

    @Test
    void rejectsUserinfoInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://user:pass@127.0.0.1:1"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("basicAuthUserInfo");
    }

    @Test
    void rejectsQueryInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://127.0.0.1:1?token=abc"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("query");
    }

    @Test
    void rejectsFragmentInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://127.0.0.1:1#section"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("fragment");
    }

    @Test
    void rejectsBlankBasicAuthUserInfo() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), "   ", null, null, null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("basicAuthUserInfo");
    }

    @Test
    void rejectsNonPositiveRequestTimeout() {
        var zero = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ZERO, null, null);
        Assertions.assertThatThrownBy(() -> factory.create(zero, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("requestTimeout");
        var negative = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ofMillis(-1), null, null);
        Assertions.assertThatThrownBy(() -> factory.create(negative, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("requestTimeout");
    }

    @Test
    void rejectsSubMillisecondRequestTimeout() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ofNanos(1_500_000 - 1), null,
                null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("sub-millisecond");
    }

    @Test
    void rejectsNegativeNegativeCacheTtl() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ofMillis(-1));
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("negativeCacheTtl");
    }

    @Test
    void rejectsSubMillisecondNegativeCacheTtl() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ofNanos(1));
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("sub-millisecond");
    }

    @Test
    void zeroNegativeCacheTtlDisablesNegativeCaching() {
        try (var client = factory.create(
                new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ZERO), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void rejectsMaxCacheEntriesBelowOne() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, 0, null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("maxCacheEntries");
    }
}
