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

import io.github.tombentley.kroxylicious.manipulation.filter.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClientFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds the plugin's configuration YAML the way the proxy does — through its own config parser — and
 * asserts the accepted shapes and the failure modes of Proxy User mistakes. The plugin is resolved from
 * this jar's {@code META-INF/services} registration, exactly as the deployed proxy resolves it: a
 * stale {@code recordMembers} or {@code onAbsentMember} key on the retired record-scope plugin fails
 * binding as an unknown key — the loud backstop for configurations written against the old plugin.
 */
class SchemaRegistryValidateBindingTest {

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

    private static SchemaRegistryValidate.Config stepConfig(String yaml) throws IOException {
        RecordManipulationConfig config = bind(yaml);
        List<StepConfig> steps = config.manipulations().get(0).then().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.get(0).config()).isInstanceOf(ApplyToConfig.class);
        Object via = ((ApplyToConfig) steps.get(0).config()).via().config();
        assertThat(via).isInstanceOf(SchemaRegistryValidate.Config.class);
        return (SchemaRegistryValidate.Config) via;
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
                              plugin: SchemaRegistryValidate
                              config:
                """ + configBody.indent(18);
    }

    @Test
    void bindsTheFullyPopulatedConfig() throws IOException {
        SchemaRegistryValidate.Config config = stepConfig(stepYaml("""
                service: registry
                avroMaxDecodedItems: 42
                treeType: AVRO-Generic
                compilerDefaults:
                  - plugin: AvroSchemaCompiler
                    config: { preFlightWalk: false }
                """));
        assertThat(config.service()).isEqualTo("registry");
        assertThat(config.avroMaxDecodedItems()).isEqualTo(42);
        // the token is normalised at binding time
        assertThat(config.treeType()).isEqualTo("avro-generic");
        assertThat(config.compilerDefaults()).hasSize(1);
        SchemaRegistryClientFactory.CompilerDefault wiring = config.compilerDefaults().get(0);
        assertThat(wiring.plugin()).isEqualTo("AvroSchemaCompiler");
        // the proxy's parser bound the block against the plugin's typed configuration at parse time
        assertThat(wiring.config()).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompilerConfig.class);
    }

    @Test
    void bindsAvroMaxDecodedItems() throws IOException {
        SchemaRegistryValidate.Config config = stepConfig(stepYaml("service: registry\navroMaxDecodedItems: 42"));
        assertThat(config.avroMaxDecodedItems()).isEqualTo(42);
        assertThat(config.treeType()).isNull();
    }

    @Test
    void negativeAvroMaxDecodedItemsFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\navroMaxDecodedItems: -1"), "avroMaxDecodedItems");
    }

    @Test
    void blankTreeTypeFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\ntreeType: \"   \""), "treeType");
    }

    @Test
    void appliesTheDocumentedDefaults() throws IOException {
        SchemaRegistryValidate.Config config = stepConfig(stepYaml("service: registry"));
        assertThat(config.service()).isEqualTo("registry");
        assertThat(config.avroMaxDecodedItems()).isNull();
        assertThat(config.treeType()).isNull();
    }

    @Test
    void theRetiredRecordMembersKeyFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\nrecordMembers: [recordValue]"), "recordMembers");
    }

    @Test
    void theRetiredMembersKeyFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\nmembers: [recordValue]"), "members");
    }

    @Test
    void theRetiredOnAbsentMemberKeyFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\nonAbsentMember: fail"), "onAbsentMember");
    }

    @Test
    void bindsStepCompilerDefaults() throws IOException {
        SchemaRegistryValidate.Config config = stepConfig(stepYaml("""
                service: registry
                compilerDefaults:
                  - plugin: AvroSchemaCompiler
                    config: {}
                """));
        assertThat(config.compilerDefaults()).hasSize(1);
        assertThat(config.compilerDefaults().get(0).plugin()).isEqualTo("AvroSchemaCompiler");
    }

    @Test
    void absentCompilerDefaultsBindsNull() throws IOException {
        SchemaRegistryValidate.Config config = stepConfig(stepYaml("service: registry"));
        assertThat(config.compilerDefaults()).isNull();
    }

    @Test
    void anUnknownCompilerPluginInStepCompilerDefaultsFailsAtParseTime() {
        assertBindingFails(stepYaml("""
                service: registry
                compilerDefaults:
                  - plugin: NoSuchCompiler
                    config: {}
                """), "NoSuchCompiler");
    }

    @Test
    void anUnknownKeyInsideAStepCompilerDefaultsBoundConfigFailsAtParseTime() {
        assertBindingFails(stepYaml("""
                service: registry
                compilerDefaults:
                  - plugin: AvroSchemaCompiler
                    config: { bogus: 1 }
                """), "bogus");
    }

    @Test
    void aMissingConfigBlockInStepCompilerDefaultsFailsAtParseTime() {
        assertBindingFails(stepYaml("""
                service: registry
                compilerDefaults:
                  - plugin: AvroSchemaCompiler
                """), "config");
    }

    @Test
    void aMissingPluginNameInStepCompilerDefaultsFailsAtParseTime() {
        assertBindingFails(stepYaml("""
                service: registry
                compilerDefaults:
                  - config: {}
                """), "plugin");
    }

    @Test
    void anUnknownKeyFailsAtStartup() {
        assertBindingFails(stepYaml("service: registry\nbogus: 1"), "bogus");
    }
}
