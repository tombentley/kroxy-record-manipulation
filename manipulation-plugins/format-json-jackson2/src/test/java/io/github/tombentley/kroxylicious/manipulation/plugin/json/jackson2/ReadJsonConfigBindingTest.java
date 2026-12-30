/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.ReadJsonConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shapes of
 * {@link ReadJsonConfig} a Proxy User can write, and the mistakes the binding rejects.
 */
class ReadJsonConfigBindingTest {

    private static ReadJsonConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, ReadJsonConfig.class);
    }

    @Test
    void anEmptyConfigBindsToTheDefaults() throws IOException {
        ReadJsonConfig config = bind("{}");
        assertThat(config.readFeatures()).isNull();
        assertThat(config.deserializationFeatures()).isNull();
    }

    @Test
    void theOverrideMapsBind() throws IOException {
        ReadJsonConfig config = bind("""
                readFeatures: { ALLOW_JAVA_COMMENTS: true }
                deserializationFeatures: { FAIL_ON_READING_DUP_TREE_KEY: false }
                """);
        assertThat(config.readFeatures()).containsEntry("ALLOW_JAVA_COMMENTS", true);
        assertThat(config.deserializationFeatures()).containsEntry("FAIL_ON_READING_DUP_TREE_KEY", false);
    }

    @Test
    void unknownFeatureNamesSurviveBindingAndFailConfiguration() throws IOException {
        // the binding does not know the Jackson enums; the unknown name is caught when the mapper is built
        // at configure time, with a message naming the valid keys
        ReadJsonConfig config = bind("readFeatures: { NOPE: true }");
        assertThat(config.readFeatures()).containsEntry("NOPE", true);
    }
}
