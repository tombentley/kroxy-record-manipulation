/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceInitializationContext;

/**
 * A service plugin used by the filter's configuration-binding tests: it records what it was created with and
 * whether it was closed, so tests can assert the startup and shutdown lifecycles without any I/O.
 */
@Plugin(configType = TestServiceFactory.Config.class)
public class TestServiceFactory
        implements ServiceFactory<TestServiceFactory.Config, TestServiceFactory.Service> {

    /**
     * The plugin's configuration.
     * @param url an arbitrary setting to prove the config object round-trips
     * @param failOnCreate when true the factory throws, to exercise startup failure paths
     */
    public record Config(String url, boolean failOnCreate) {}

    /**
     * The created service.
     */
    public static final class Service implements AutoCloseable {
        private final Config config;
        private boolean closed;

        Service(Config config) {
            this.config = config;
        }

        public Config config() {
            return config;
        }

        public boolean closed() {
            return closed;
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }

    @Override
    public Service create(Config config, ServiceInitializationContext context) {
        if (config.failOnCreate()) {
            throw new IllegalStateException("boom (url=" + config.url() + ")");
        }
        return new Service(config);
    }
}
