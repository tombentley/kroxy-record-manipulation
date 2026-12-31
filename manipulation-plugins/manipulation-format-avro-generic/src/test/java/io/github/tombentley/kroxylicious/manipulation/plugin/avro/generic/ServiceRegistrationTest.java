/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction.AvroRedaction;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation.AvroDomainValidation;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompiler;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The jar's service registration must list the compiler and the reader shipped here: a typo in a services
 * file would otherwise surface as a plugin that silently never resolves at the proxy. Other jars on the test
 * classpath may register their own plugins; the assertions are scoped to this module's packages.
 */
class ServiceRegistrationTest {

    @Test
    void theServicesFileListsTheShippedSchemaCompiler() {
        ServiceLoader<SchemaCompiler> loader = ServiceLoader.load(SchemaCompiler.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName())
                .filter(name -> name.startsWith("io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic."))
                .collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(AvroSchemaCompiler.class.getName());
    }

    @Test
    void theServicesFileListsTheShippedPayloadTransformService() {
        ServiceLoader<PayloadTransformService> loader = ServiceLoader.load(PayloadTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName())
                .filter(name -> name.startsWith("io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic."))
                .collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(ReadAvro.class.getName(), WriteAvro.class.getName(),
                        AvroDomainValidation.class.getName(), AvroRedaction.class.getName());
    }
}
