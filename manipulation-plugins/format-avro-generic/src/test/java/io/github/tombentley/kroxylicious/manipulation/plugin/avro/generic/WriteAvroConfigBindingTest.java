/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.WriteAvroConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shapes of
 * {@link WriteAvroConfig} a Proxy User can write, and the mistakes the binding rejects.
 */
class WriteAvroConfigBindingTest {

    private static WriteAvroConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, WriteAvroConfig.class);
    }

    private static List<String> messagesOf(Throwable e) {
        List<String> messages = new ArrayList<>();
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null) {
                messages.add(t.getMessage());
            }
        }
        return messages;
    }

    private static void assertBindingFails(String yaml, String messagePart) {
        assertThatThrownBy(() -> bind(yaml))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(message -> message.contains(messagePart)));
    }

    @Test
    void anEmptyConfigBindsToTheBinaryDefault() throws IOException {
        assertThat(bind("{}").encoding()).isNull();
    }

    @Test
    void theBinaryEncodingBinds() throws IOException {
        assertThat(bind("encoding: binary").encoding()).isEqualTo("binary");
    }

    @Test
    void theJsonEncodingBinds() throws IOException {
        assertThat(bind("encoding: json").encoding()).isEqualTo("json");
    }

    @Test
    void theEncodingTokenIsCaseInsensitiveAndTrimmed() throws IOException {
        assertThat(bind("encoding: Binary").encoding()).isEqualTo("binary");
        assertThat(bind("encoding: ' JSON '").encoding()).isEqualTo("json");
    }

    @Test
    void anUnknownEncodingFailsBinding() {
        assertBindingFails("encoding: yaml", "encoding");
    }

    @Test
    void aBlankEncodingFailsBinding() {
        assertBindingFails("encoding: '   '", "encoding");
    }
}
