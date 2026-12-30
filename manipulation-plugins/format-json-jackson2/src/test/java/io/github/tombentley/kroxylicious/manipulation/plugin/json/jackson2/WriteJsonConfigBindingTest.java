/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.WriteJsonConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shapes of
 * {@link WriteJsonConfig} a Proxy User can write, and the mistakes the binding rejects.
 */
class WriteJsonConfigBindingTest {

    private static WriteJsonConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, WriteJsonConfig.class);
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

    @Test
    void anEmptyConfigBinds() throws IOException {
        assertThat(bind("{}")).isNotNull();
    }

    @Test
    void anyConfiguredKnobFailsBinding() {
        // v1 carries no knobs — a typo must fail fast, not be silently ignored
        assertThatThrownBy(() -> bind("readFeatures: { ALLOW_JAVA_COMMENTS: true }"))
                .satisfies(e -> assertThat(messagesOf(e))
                        .anyMatch(message -> message.contains("readFeatures") || message.contains("Unrecognized")));
    }
}
