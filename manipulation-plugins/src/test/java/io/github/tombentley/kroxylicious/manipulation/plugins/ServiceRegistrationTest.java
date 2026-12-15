/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The jar's service registration must stay in step with the plugins shipped here: every listed class is
 * loadable through the SPI's ServiceLoader, and the shipped plugins are reachable that way (a typo in the
 * services file would otherwise surface as a plugin that silently never resolves at the proxy).
 */
class ServiceRegistrationTest {

    @Test
    void theServicesFileListsExactlyTheShippedPlugins() {
        ServiceLoader<RecordTransformService> loader = ServiceLoader.load(RecordTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName())
                .collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(InjectHeader.class.getName(), OnError.class.getName());
    }

    @Test
    void thePayloadServicesFileRegistersChain() {
        // Other payload-scope plugins may share this jar's test classpath (e.g. the JSON format module used
        // in these tests); what must hold is that Chain is registered and loadable.
        ServiceLoader<PayloadTransformService> loader = ServiceLoader.load(PayloadTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName()))
                .contains(Chain.class.getName());
    }
}
