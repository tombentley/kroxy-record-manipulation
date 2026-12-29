/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.jsonvalidate;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * The plugin registers itself through the ServiceLoader file, exactly like every other manipulation plugin —
 * the proxy runtime discovers it at startup.
 */
class ServiceRegistrationTest {

    @Test
    void servicesFileNamesThePlugin() throws IOException {
        try (InputStream in = ServiceRegistrationTest.class.getClassLoader()
                .getResourceAsStream("META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService")) {
            Assertions.assertThat(in).as("the ServiceLoader file must be on the classpath").isNotNull();
            Assertions.assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8).trim())
                    .isEqualTo("io.github.tombentley.kroxylicious.manipulation.jsonvalidate.JsonDomainValidate");
        }
    }
}
