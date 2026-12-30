/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SchemaValidationConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shapes of
 * {@link SchemaValidationConfig} a Proxy User can write, and the mistakes the binding rejects.
 */
class SchemaValidationConfigBindingTest {

    private static SchemaValidationConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, SchemaValidationConfig.class);
    }

    @Test
    void anEmptyConfigBindsToTheDefaults() throws IOException {
        assertThat(bind("{}").treeType()).isNull();
    }

    @Test
    void treeTypeIsNormalisedToLowerCase() throws IOException {
        assertThat(bind("treeType: AVRO-Generic").treeType()).isEqualTo("avro-generic");
    }

    @Test
    void aBlankTreeTypeFailsAtStartup() {
        assertThatThrownBy(() -> bind("treeType: \"   \""))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(message -> message.contains("treeType")));
    }

    @Test
    void anUnknownKeyFailsAtStartup() {
        assertThatThrownBy(() -> bind("treeType: jackson2\nbogus: 1"))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(message -> message.contains("bogus")));
    }

    private static java.util.List<String> messagesOf(Throwable e) {
        java.util.List<String> messages = new java.util.ArrayList<>();
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null) {
                messages.add(t.getMessage());
            }
        }
        return messages;
    }
}
