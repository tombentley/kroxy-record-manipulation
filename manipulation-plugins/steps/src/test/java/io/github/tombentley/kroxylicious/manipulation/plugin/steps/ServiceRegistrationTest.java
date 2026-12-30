/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.ServiceLoader;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The jar's service registration must stay in step with the plugins shipped here: every listed class is
 * loadable through the SPI's ServiceLoader, and the shipped plugins are reachable that way (a typo in the
 * services file would otherwise surface as a plugin that silently never resolves at the proxy). The
 * exact-contents check reads this module's own services file rather than the classpath-wide ServiceLoader,
 * so it is insensitive to other modules' plugins sharing the test classpath.
 */
class ServiceRegistrationTest {

    private static final String RECORD_SCOPE = "META-INF/services/io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService";
    private static final String PAYLOAD_SCOPE = "META-INF/services/io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService";

    private static List<String> servicesFileLines(String resource) throws IOException {
        try (InputStream in = ServiceRegistrationTest.class.getClassLoader().getResourceAsStream(resource)) {
            assertThat(in).as("the services file %s must exist in this jar", resource).isNotNull();
            String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return content.lines()
                    .map(String::trim)
                    .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                    .toList();
        }
    }

    @Test
    void theRecordServicesFileListsExactlyTheShippedPlugins() throws IOException {
        assertThat(servicesFileLines(RECORD_SCOPE)).containsExactlyInAnyOrder(
                InjectHeader.class.getName(), OnError.class.getName(), ApplyTo.class.getName());
    }

    @Test
    void thePayloadServicesFileListsExactlyTheShippedPlugins() throws IOException {
        assertThat(servicesFileLines(PAYLOAD_SCOPE)).containsExactlyInAnyOrder(
                Chain.class.getName(), FailOnNull.class.getName(),
                RemoveMemberOnNull.class.getName(), SynthesizeIfNull.class.getName(),
                SchemaValidation.class.getName());
    }

    @Test
    void theListedRecordScopePluginsAreLoadableThroughTheServiceLoader() {
        ServiceLoader<RecordTransformService> loader = ServiceLoader.load(RecordTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName()))
                .contains(InjectHeader.class.getName(), OnError.class.getName(), ApplyTo.class.getName());
    }

    @Test
    void theListedPayloadScopePluginsAreLoadableThroughTheServiceLoader() {
        ServiceLoader<PayloadTransformService> loader = ServiceLoader.load(PayloadTransformService.class);

        assertThat(StreamSupport.stream(loader.spliterator(), false)
                .map(service -> service.getClass().getName()))
                .contains(Chain.class.getName(), FailOnNull.class.getName(),
                        RemoveMemberOnNull.class.getName(), SynthesizeIfNull.class.getName(),
                        SchemaValidation.class.getName());
    }
}
