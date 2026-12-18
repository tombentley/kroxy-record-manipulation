/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.ServiceLoader;
import java.util.stream.StreamSupport;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceFactory;

/**
 * Verifies the jar's service registrations resolve the way the proxy's plugin registry needs them.
 */
class ServiceRegistrationTest {

    @Test
    void registersPayloadTransformService() {
        var providers = StreamSupport.stream(
                ServiceLoader.load(PayloadTransformService.class).spliterator(), false)
                .map(p -> p.getClass().getSimpleName())
                .toList();
        Assertions.assertThat(providers).contains("SchemaRegistryValidate");
    }

    @Test
    void registersServiceFactory() {
        var providers = StreamSupport.stream(
                ServiceLoader.load(ServiceFactory.class).spliterator(), false)
                .map(p -> p.getClass().getSimpleName())
                .toList();
        Assertions.assertThat(providers).contains("SchemaRegistryClientFactory");
    }
}
