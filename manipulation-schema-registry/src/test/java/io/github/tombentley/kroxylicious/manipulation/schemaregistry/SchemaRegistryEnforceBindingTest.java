/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.io.IOException;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds the plugin's configuration YAML the way the proxy does — through its own config parser — and
 * asserts the accepted shapes and the failure modes of Proxy User mistakes. The plugin is resolved from
 * this jar's {@code META-INF/services} registration, exactly as the deployed proxy resolves it.
 */
class SchemaRegistryEnforceBindingTest {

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

    private static SchemaRegistryEnforce.Config stepConfig(String yaml) throws IOException {
        RecordManipulationConfig config = bind(yaml);
        List<StepConfig> steps = config.manipulations().get(0).then().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.get(0).config()).isInstanceOf(SchemaRegistryEnforce.Config.class);
        return (SchemaRegistryEnforce.Config) steps.get(0).config();
    }

    @Test
    void bindsTheFullyPopulatedConfig() throws IOException {
        SchemaRegistryEnforce.Config config = stepConfig("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            recordMembers: [recordKey, recordValue]
                            onAbsentMember: fail
                """);
        assertThat(config.service()).isEqualTo("registry");
        assertThat(config.recordMembers()).extracting(RecordMemberTarget::kind)
                .containsExactly(RecordMemberTarget.Kind.KEY, RecordMemberTarget.Kind.VALUE);
        assertThat(config.onAbsentMember()).isEqualTo("fail");
    }

    @Test
    void bindsAvroMaxDecodedItems() throws IOException {
        SchemaRegistryEnforce.Config config = stepConfig("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            avroMaxDecodedItems: 42
                """);
        assertThat(config.avroMaxDecodedItems()).isEqualTo(42);
    }

    @Test
    void negativeAvroMaxDecodedItemsFailsAtStartup() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            avroMaxDecodedItems: -1
                """, "avroMaxDecodedItems");
    }

    @Test
    void appliesTheDocumentedDefaults() throws IOException {
        SchemaRegistryEnforce.Config config = stepConfig("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config: { service: registry }
                """);
        assertThat(config.recordMembers()).extracting(RecordMemberTarget::kind)
                .containsExactly(RecordMemberTarget.Kind.VALUE);
        assertThat(config.onAbsentMember()).isNull();
    }

    @Test
    void theOldMembersKeyNowFailsAtStartup() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            members: [recordValue]
                """, "members");
    }

    @Test
    void theOldAbsentKeyNowFailsAtStartup() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            absent: fail
                """, "absent");
    }

    @Test
    void anUnknownKeyFailsAtStartup() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            bogus: 1
                """, "bogus");
    }

    @Test
    void emptyRecordMembersIsRejected() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: SchemaRegistryEnforce
                          config:
                            service: registry
                            recordMembers: []
                """, "recordMembers must not be empty");
    }
}
