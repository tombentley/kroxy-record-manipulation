/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame;

import java.io.IOException;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shapes of
 * {@link SchemaResolutionConfig} the plan commits to: the framed shape, the two configured-schema sources,
 * and the mistakes a Proxy User can make with them.
 */
class SchemaResolutionConfigBindingTest {

    private static SchemaResolutionConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, SchemaResolutionConfig.class);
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

    private static void assertBindingFails(String yaml, String messagePart) {
        assertThatThrownBy(() -> bind(yaml))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(message -> message.contains(messagePart)));
    }

    @Test
    void theFramedCommonCaseBinds() throws IOException {
        SchemaResolutionConfig config = bind("""
                framing: confluent
                service: registry
                """);
        assertThat(config.framing()).isEqualTo("confluent");
        assertThat(config.service()).isEqualTo("registry");
        assertThat(config.schema()).isNull();
    }

    @Test
    void theHeaderShapeBinds() throws IOException {
        SchemaResolutionConfig config = bind("""
                framing: header
                service: registry
                idHeader: __value_schema_id
                idBytes: 8
                """);
        assertThat(config.framing()).isEqualTo("header");
        assertThat(config.idHeader()).isEqualTo("__value_schema_id");
        assertThat(config.idBytes()).isEqualTo(8);
    }

    @Test
    void aFileConfiguredSchemaBinds() throws IOException {
        SchemaResolutionConfig config = bind("""
                schema:
                  file: /etc/kroxylicious/orders.avsc
                  rawType: AVRO
                  compiler: AvroSchemaCompiler
                """);
        assertThat(config.schema().file()).isEqualTo("/etc/kroxylicious/orders.avsc");
        assertThat(config.schema().rawType()).isEqualTo("AVRO");
        assertThat(config.framing()).isNull();
    }

    @Test
    void aRegistryReferenceSchemaBinds() throws IOException {
        SchemaResolutionConfig config = bind("""
                schema: { service: registry, contentId: 1234 }
                """);
        assertThat(config.schema().service()).isEqualTo("registry");
        assertThat(config.schema().contentId()).isEqualTo(1234);
    }

    @Test
    void aFramedAndConfiguredShapeTogetherIsRefused() {
        assertBindingFails("""
                framing: confluent
                service: registry
                schema: { file: /etc/kroxylicious/orders.avsc, rawType: AVRO, compiler: AvroSchemaCompiler }
                """, "mutually exclusive");
    }

    @Test
    void neitherShapeIsRefused() {
        assertBindingFails("""
                service: registry
                """, "exactly one shape");
    }

    @Test
    void aSchemaBlockWithBothSourcesIsRefused() {
        assertBindingFails("""
                schema:
                  file: /etc/kroxylicious/orders.avsc
                  rawType: AVRO
                  compiler: AvroSchemaCompiler
                  service: registry
                  contentId: 1234
                """, "exactly one source");
    }

    @Test
    void anEncodingKeyInTheSchemaBlockIsRefused() {
        // the wire encoding is a reader concern (ReadAvro), not a resolver concern
        assertBindingFails("""
                schema: { file: /etc/kroxylicious/orders.avsc, rawType: AVRO, compiler: AvroSchemaCompiler, encoding: binary }
                """, "encoding");
    }

    @Test
    void aSchemaBlockWithNoSourceIsRefused() {
        assertBindingFails("""
                schema: { rawType: AVRO }
                """, "exactly one source");
    }

    @Test
    void anUnknownPropertyIsRefused() {
        assertBindingFails("""
                framing: confluent
                service: registry
                deframeMode: strict
                """, "deframeMode");
    }
}
