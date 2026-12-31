/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication.JsonPatchApplication;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.propertydeletion.JsonPropertyDeletion;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction.JsonRedaction;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation.JsonDomainValidation;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The jar's service registration must list the plugins shipped here: every listed class is loadable through
 * the SPI's ServiceLoader, so a typo in the services file cannot surface as a plugin that silently never
 * resolves at the proxy. Other jars on the test classpath may register their own providers; the assertion is
 * scoped to this module's packages.
 */
class ServiceRegistrationTest {

    @Test
    void theServicesFileListsExactlyTheShippedPlugins() {
        ServiceLoader<PayloadTransformService> loader = ServiceLoader.load(PayloadTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName())
                .filter(name -> name.startsWith("io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2."))
                .collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(
                        JsonPatchApplication.class.getName(),
                        JsonPropertyDeletion.class.getName(),
                        ReadJson.class.getName(),
                        WriteJson.class.getName(),
                        JsonDomainValidation.class.getName(),
                        JsonRedaction.class.getName());
    }

    @Test
    void theServicesFileListsTheShippedSchemaCompiler() {
        ServiceLoader<io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompiler> loader = ServiceLoader
                .load(io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompiler.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName())
                .filter(name -> name.startsWith("io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2."))
                .collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(JsonSchemaCompiler.class.getName());
    }
}
