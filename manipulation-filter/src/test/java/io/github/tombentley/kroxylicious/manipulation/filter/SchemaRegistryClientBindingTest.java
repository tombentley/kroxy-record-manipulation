/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.io.IOException;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.confluent.config.SchemaRegistryClientFactoryConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.NamedService;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroSchemaCompilerConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds the named service's {@code compilerDefaults} YAML the way the proxy does — through its own config
 * parser — and asserts the accepted shape and the failure modes of Proxy User mistakes: binding is strict
 * and happens at configuration-parse time, before the factory ever runs. The compilers referenced here are
 * the built-ins on the test classpath, resolved from their jars' {@code META-INF/services} registrations.
 */
class SchemaRegistryClientBindingTest {

    private static RecordManipulationConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, RecordManipulationConfig.class);
    }

    private static void assertBindingFails(String yaml, String messagePart) {
        assertThatThrownBy(() -> bind(yaml))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(message -> message.contains(messagePart)));
    }

    private static List<String> messagesOf(Throwable e) {
        List<String> messages = new java.util.ArrayList<>();
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null) {
                messages.add(t.getMessage());
            }
        }
        return messages;
    }

    private static SchemaRegistryClientFactoryConfig serviceConfig(String yaml) throws IOException {
        RecordManipulationConfig config = bind(yaml);
        NamedService service = config.services().get(0);
        assertThat(service.type()).isEqualTo("SchemaRegistryClientFactory");
        assertThat(service.config()).isInstanceOf(SchemaRegistryClientFactoryConfig.class);
        return (SchemaRegistryClientFactoryConfig) service.config();
    }

    @Test
    void bindsTheWiredAvroCompiler() throws IOException {
        SchemaRegistryClientFactoryConfig config = serviceConfig("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                      compilerDefaults:
                        - plugin: AvroSchemaCompiler
                          config: {}
                manipulations: []
                """);
        assertThat(config.compilerDefaults()).hasSize(1);
        SchemaRegistryClientFactoryConfig.CompilerDefault wiring = config.compilerDefaults().get(0);
        assertThat(wiring.plugin()).isEqualTo("AvroSchemaCompiler");
        // the proxy's parser bound the block against the plugin's typed configuration at parse time
        assertThat(wiring.config()).isInstanceOf(AvroSchemaCompilerConfig.class);
    }

    @Test
    void absentCompilerDefaultsBindsNull() throws IOException {
        SchemaRegistryClientFactoryConfig config = serviceConfig("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                manipulations: []
                """);
        assertThat(config.compilerDefaults()).isNull();
    }

    @Test
    void anUnknownCompilerPluginFailsAtParseTime() {
        assertBindingFails("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                      compilerDefaults:
                        - plugin: NoSuchCompiler
                          config: {}
                manipulations: []
                """, "NoSuchCompiler");
    }

    @Test
    void anUnknownKeyInsideABoundConfigFailsAtParseTime() {
        assertBindingFails("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                      compilerDefaults:
                        - plugin: AvroSchemaCompiler
                          config: { bogus: 1 }
                manipulations: []
                """, "bogus");
    }

    @Test
    void aMissingConfigBlockFailsAtParseTime() {
        assertBindingFails("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                      compilerDefaults:
                        - plugin: AvroSchemaCompiler
                manipulations: []
                """, "config");
    }

    @Test
    void aMissingPluginNameFailsAtParseTime() {
        assertBindingFails("""
                services:
                  - name: registry
                    type: SchemaRegistryClientFactory
                    config:
                      url: https://registry.example.internal
                      compilerDefaults:
                        - config: {}
                manipulations: []
                """, "plugin");
    }
}
