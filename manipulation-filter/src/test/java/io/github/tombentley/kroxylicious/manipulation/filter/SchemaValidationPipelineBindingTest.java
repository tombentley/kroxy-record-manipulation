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

import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SchemaValidationConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds the plugin's configuration YAML the way the proxy does — through its own config parser — and
 * asserts the accepted shapes and the failure modes of Proxy User mistakes. The plugin is resolved from the
 * {@code manipulation-core} jar's {@code META-INF/services} registration, exactly as the deployed proxy
 * resolves it: stale keys from the retired record-scope plugin fail binding as unknown keys — the loud
 * backstop for configurations written against the old plugin — and so do keys from the pre-pipeline
 * {@code SchemaValidation} configuration ({@code service:}, {@code avroMaxDecodedItems:},
 * {@code compilerDefaults:} — the carried entry is authoritative; the registry is only ever named on the
 * resolving step).
 */
class SchemaValidationPipelineBindingTest {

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

    private static SchemaValidationConfig stepConfig(String yaml) throws IOException {
        RecordManipulationConfig config = bind(yaml);
        List<StepConfig> steps = config.manipulations().get(0).then().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.get(0).config()).isInstanceOf(ApplyToConfig.class);
        Object via = ((ApplyToConfig) steps.get(0).config()).via().config();
        assertThat(via).isInstanceOf(SchemaValidationConfig.class);
        return (SchemaValidationConfig) via;
    }

    private static String stepYaml(String configBody) {
        return """
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: recordValue
                            via:
                              plugin: SchemaValidation
                              config:
                """ + configBody.indent(18);
    }

    @Test
    void bindsTheFullyPopulatedConfig() throws IOException {
        SchemaValidationConfig config = stepConfig(stepYaml("treeType: AVRO-Generic"));
        // the token is normalised at binding time
        assertThat(config.treeType()).isEqualTo("avro-generic");
    }

    @Test
    void bindsTheDocumentedDefaults() throws IOException {
        SchemaValidationConfig config = stepConfig(stepYaml("{}"));
        assertThat(config.treeType()).isNull();
    }

    @Test
    void blankTreeTypeFailsAtStartup() {
        assertBindingFails(stepYaml("treeType: \"   \""), "treeType");
    }

    @Test
    void theRetiredServiceKeyFailsAtStartup() {
        // the registry is only ever named on the resolving step; this step validates the carried entry
        assertBindingFails(stepYaml("service: registry"), "service");
    }

    @Test
    void theRetiredAvroMaxDecodedItemsKeyFailsAtStartup() {
        // the declared-items bound lives on ReadAvro, the read step
        assertBindingFails(stepYaml("avroMaxDecodedItems: 42"), "avroMaxDecodedItems");
    }

    @Test
    void theRetiredCompilerDefaultsKeyFailsAtStartup() {
        assertBindingFails(stepYaml("""
                compilerDefaults:
                  - plugin: AvroSchemaCompiler
                    config: { preFlightWalk: false }
                """), "compilerDefaults");
    }

    @Test
    void theRetiredRecordMembersKeyFailsAtStartup() {
        assertBindingFails(stepYaml("recordMembers: [recordValue]"), "recordMembers");
    }

    @Test
    void theRetiredMembersKeyFailsAtStartup() {
        assertBindingFails(stepYaml("members: [recordValue]"), "members");
    }

    @Test
    void theRetiredOnAbsentMemberKeyFailsAtStartup() {
        assertBindingFails(stepYaml("onAbsentMember: fail"), "onAbsentMember");
    }

    @Test
    void anUnknownKeyFailsAtStartup() {
        assertBindingFails(stepYaml("bogus: 1"), "bogus");
    }
}
