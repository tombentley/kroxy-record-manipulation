/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.filter.TestServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Binds YAML the way the proxy does — through its own config parser — and asserts the shape of the resulting
 * {@link RecordManipulationConfig} and the failure modes of Proxy User mistakes.
 */
class RecordManipulationConfigBindingTest {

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

    @Test
    void bindsAFullyPopulatedConfig() throws IOException {
        var config = bind("""
                windowSize: 7
                onError: { policy: respond }
                services:
                  - name: registry
                    type: TestServiceFactory
                    config: { url: https://registry.example.internal, failOnCreate: false }
                manipulations:
                  - when:
                      direction: INTO_CLUSTER
                      inTopic: { withName: orders }
                      clientSubject:
                        containsPrincipal:
                          withType: io.kroxylicious.proxy.authentication.User
                          withName: alice
                    then:
                      compressionType: zstd
                      shiftTimestampBy: 5m
                      steps: []
                      onError: { policy: drop }
                """);

        assertThat(config.windowSize()).isEqualTo(7);
        assertThat(config.onError().policy()).isEqualTo(ErrorPolicy.Policy.RESPOND);
        assertThat(config.services()).hasSize(1);
        assertThat(config.services().get(0).name()).isEqualTo("registry");
        assertThat(config.services().get(0).type()).isEqualTo("TestServiceFactory");
        assertThat(config.services().get(0).config()).isEqualTo(new TestServiceFactory.Config("https://registry.example.internal", false));

        assertThat(config.manipulations()).hasSize(1);
        var m = config.manipulations().get(0);
        assertThat(m.when().direction()).isEqualTo(Direction.INTO_CLUSTER);
        assertThat(m.when().inTopic()).isEqualTo(TopicName.is("orders"));
        assertThat(m.when().clientSubject().containsPrincipal())
                .isEqualTo(PrincipalMatch.is("io.kroxylicious.proxy.authentication.User", "alice"));
        assertThat(m.then().compressionType()).isEqualTo(CompressionTarget.ZSTD);
        assertThat(m.then().shiftTimestampBy()).isEqualTo(Duration.ofMinutes(5));
        assertThat(m.then().steps()).isEmpty();
        assertThat(m.then().onError().policy()).isEqualTo(ErrorPolicy.Policy.DROP);
    }

    @Test
    void appliesDefaultsWhenOptionalMembersAreAbsent() throws IOException {
        var config = bind("""
                manipulations:
                  - when: { direction: OUT_OF_CLUSTER }
                    then: {}
                """);

        assertThat(config.windowSize()).isEqualTo(RecordManipulationConfig.DEFAULT_WINDOW_SIZE);
        assertThat(config.onError().policy()).isEqualTo(ErrorPolicy.Policy.FAIL);
        assertThat(config.services()).isEmpty();
        var m = config.manipulations().get(0);
        assertThat(m.when().inTopic()).isNull();
        assertThat(m.when().clientSubject()).isNull();
        assertThat(m.then().compressionType()).isEqualTo(CompressionTarget.PRESERVE);
        assertThat(m.then().shiftTimestampBy()).isNull();
        assertThat(m.then().steps()).isEmpty();
        assertThat(m.then().onError()).isNull();
    }

    @Test
    void bindsCompactDurationSpellingsOfShiftTimestampBy() throws IOException {
        // same compact duration format the proxy uses everywhere else (e.g. 5m, 1h30m)
        var minutes = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: 5m }
                """);
        assertThat(minutes.manipulations().get(0).then().shiftTimestampBy()).isEqualTo(Duration.ofMinutes(5));

        var compound = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: 1h30m }
                """);
        assertThat(compound.manipulations().get(0).then().shiftTimestampBy()).isEqualTo(Duration.ofMinutes(90));

        var negative = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: -1h30m }
                """);
        assertThat(negative.manipulations().get(0).then().shiftTimestampBy()).isEqualTo(Duration.ofMinutes(-90));
    }

    @Test
    void rejectsIso8601SpellingOfShiftTimestampBy() {
        // deliberately unsupported: one duration spelling across the proxy's config, no niceties
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: PT5M }
                """, "Expected a string time duration");
    }

    @Test
    void rejectsEmptyTimestampShift() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: "" }
                """, "Expected a string time duration");
    }

    @Test
    void rejectsGarbageTimestampShift() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { shiftTimestampBy: soon }
                """, "Expected a string time duration");
    }

    @Test
    void rejectsZeroWindowSize() {
        assertBindingFails("""
                windowSize: 0
                manipulations: []
                """, "windowSize must be at least 1");
    }

    @Test
    void rejectsUnknownPolicy() {
        assertBindingFails("""
                onError: { policy: explode }
                manipulations: []
                """, "Unknown onError policy 'explode'");
    }

    @Test
    void policyBindingIsCaseInsensitive() throws IOException {
        var config = bind("""
                onError: { policy: FAIL }
                manipulations: []
                """);
        assertThat(config.onError().policy()).isEqualTo(ErrorPolicy.Policy.FAIL);

        var config2 = bind("""
                onError: { policy: Respond }
                manipulations: []
                """);
        assertThat(config2.onError().policy()).isEqualTo(ErrorPolicy.Policy.RESPOND);
    }

    @Test
    void rejectsMissingDirection() {
        assertBindingFails("""
                manipulations:
                  - when: { inTopic: { withName: orders } }
                    then: {}
                """, "direction");
    }

    @Test
    void rejectsUnknownCompressionType() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { compressionType: brotli }
                """, "Unknown compressionType 'brotli'");
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { compressionType: BROTLI }
                """, "Unknown compressionType 'BROTLI'");
    }

    @Test
    void bindsEveryCompressionSpellingCaseInsensitively() throws IOException {
        for (CompressionTarget target : CompressionTarget.values()) {
            var lower = bind("""
                    manipulations:
                      - when: { direction: INTO_CLUSTER }
                        then: { compressionType: %s }
                    """.formatted(target.wire()));
            assertThat(lower.manipulations().get(0).then().compressionType()).isEqualTo(target);

            var upper = bind("""
                    manipulations:
                      - when: { direction: INTO_CLUSTER }
                        then: { compressionType: %s }
                    """.formatted(target.name()));
            assertThat(upper.manipulations().get(0).then().compressionType()).isEqualTo(target);
        }
    }

    @Test
    void compressionTypeSpellingsAreTheKafkaLowercaseOnes() throws IOException {
        var config = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then: { compressionType: preserve }
                """);
        assertThat(config.manipulations().get(0).then().compressionType()).isEqualTo(CompressionTarget.PRESERVE);
        assertThat(CompressionTarget.PRESERVE.wire()).isEqualTo("preserve");
        assertThat(CompressionTarget.NONE.wire()).isEqualTo("none");
        assertThat(CompressionTarget.GZIP.wire()).isEqualTo("gzip");
        assertThat(CompressionTarget.SNAPPY.wire()).isEqualTo("snappy");
        assertThat(CompressionTarget.LZ4.wire()).isEqualTo("lz4");
        assertThat(CompressionTarget.ZSTD.wire()).isEqualTo("zstd");
    }

    @Test
    void rejectsAmbiguousTopicNameForms() {
        assertBindingFails("""
                manipulations:
                  - when:
                      direction: INTO_CLUSTER
                      inTopic: { withName: orders, withNameMatching: "ord-.*" }
                    then: {}
                """, TopicName.MSG);
    }

    @Test
    void rejectsUnknownServiceTypeAtStartup() {
        // The proxy resolves the concrete config type of a named service at bind time; an unknown
        // implementation name fails startup before the filter is ever initialized.
        assertBindingFails("""
                services:
                  - name: registry
                    type: DoesNotExistServiceType
                    config: { url: https://registry.example.internal }
                manipulations: []
                """, "DoesNotExistServiceType");
    }

    @Test
    void rejectsStepWithMissingPlugin() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - config: { key: x }
                """, "plugin");
    }

    @Test
    void rejectsStepWithEmptyPlugin() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ""
                          config: { key: x }
                """, "plugin instance for name ''");
    }

    @Test
    void applyToStepBindsItsNestedPayloadPluginConfig() throws IOException {
        var config = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: recordValue
                            via: { plugin: EchoPayload, config: {} }
                """);
        var steps = config.manipulations().get(0).then().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.get(0).config()).isInstanceOf(ApplyToConfig.class);
        var applyTo = (ApplyToConfig) steps.get(0).config();
        assertThat(applyTo.recordMember().kind()).isEqualTo(RecordMemberTarget.Kind.VALUE);
        assertThat(applyTo.via().plugin()).isEqualTo("EchoPayload");
        assertThat(applyTo.via().config()).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.testplugins.EchoPayload.Config.class);
    }

    @Test
    void applyToRejectsTheOldToKeyAtStartup() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            to: value
                            via: { plugin: EchoPayload }
                """, "to");
    }

    @Test
    void applyToHeaderTargetBindsWithAnExactName() throws IOException {
        var config = bind("""
                manipulations:
                  - when: { direction: OUT_OF_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: 'headersWithKey(x-auth-token)'
                            via: { plugin: EchoPayload }
                """);
        var applyTo = (ApplyToConfig) config.manipulations().get(0).then().steps().get(0).config();
        assertThat(applyTo.recordMember().kind()).isEqualTo(RecordMemberTarget.Kind.HEADERS_WITH_KEY);
        assertThat(applyTo.recordMember().headerName()).isEqualTo("x-auth-token");
        assertThat(applyTo.via().config()).isNull();
    }

    @Test
    void applyToRejectsTheStaleOnAbsentMemberKeyAtBinding() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: recordValue
                            onAbsentMember: fail
                            via: { plugin: EchoPayload }
                """, "onAbsentMember");
    }

    @Test
    void applyToViaUnknownPayloadPluginFailsBinding() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: recordValue
                            via: { plugin: NoSuchPayloadPlugin, config: {} }
                """, "NoSuchPayloadPlugin");
    }

    @Test
    void applyToRejectsAMalformedTargetAtBinding() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: 'headersWithKey()'
                            via: { plugin: EchoPayload }
                """, "header name");
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: 'recordValue(extra)'
                            via: { plugin: EchoPayload }
                """, "recordValue");
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: ApplyTo
                          config:
                            recordMember: 'headersWithKey(a)b)'
                            via: { plugin: EchoPayload }
                """, "parentheses");
    }

    @Test
    void stepsBindToTheStepPluginsOwnConfigType() throws IOException {
        // Step plugin configs are bound against the plugin's own config type, which the proxy resolves
        // when binding; RecordingPlugin takes { id }.
        var config = bind("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: RecordingPlugin
                          config: { id: my-step }
                """);
        var steps = config.manipulations().get(0).then().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.get(0).plugin()).isEqualTo("RecordingPlugin");
        assertThat(steps.get(0).config()).isEqualTo(new RecordingPlugin.Config("my-step"));
    }

    @Test
    void unknownStepPluginFailsBinding() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: DoesNotExistStepPlugin
                          config: { id: x }
                """, "DoesNotExistStepPlugin");
    }

    @Test
    void stepPluginConfigBoundThroughThePluginRegistryStillFailsForBadConfigs() {
        assertBindingFails("""
                manipulations:
                  - when: { direction: INTO_CLUSTER }
                    then:
                      steps:
                        - plugin: RecordingPlugin
                          config: { nope: x }
                """, "Missing required creator property 'id'");
    }

    @Test
    void rejectsDuplicateServiceNamesOnlyAtStartup() throws IOException {
        // Duplicates bind fine; they are rejected when the filter is initialized (creation time).
        var config = bind("""
                services:
                  - { name: registry, type: TestServiceFactory, config: { url: a, failOnCreate: false } }
                  - { name: registry, type: TestServiceFactory, config: { url: b, failOnCreate: false } }
                manipulations: []
                """);
        assertThat(config.services()).hasSize(2);
    }

    // --- resourceControl ---------------------------------------------------------------------

    @Test
    void resourceControlDefaultsWhenAbsent() throws IOException {
        var config = bind("""
                manipulations:
                  - when: { direction: OUT_OF_CLUSTER }
                    then: {}
                """);

        assertThat(config.resourceControl().inflightBudgetBytes()).isEqualTo(ResourceControl.DEFAULT_INFLIGHT_BUDGET_BYTES);
        assertThat(config.resourceControl().decompressedBatchLimitBytes()).isEqualTo(ResourceControl.DEFAULT_DECOMPRESSED_BATCH_LIMIT_BYTES);
        assertThat(config.resourceControl().maxRecordsPerBatch()).isEqualTo(ResourceControl.DEFAULT_MAX_RECORDS_PER_BATCH);
        assertThat(config.resourceControl().compressionRatio()).isEqualTo(ResourceControl.DEFAULT_COMPRESSION_RATIO);
        assertThat(config.resourceControl().outputToInputSizeRatio()).isEqualTo(ResourceControl.DEFAULT_OUTPUT_TO_INPUT_SIZE_RATIO);
    }

    @Test
    void resourceControlBindsCompactBinarySizes() throws IOException {
        var config = bind("""
                resourceControl:
                  inflightBudgetBytes: 256Mi
                  decompressedBatchLimitBytes: 32Mi
                  maxRecordsPerBatch: 500
                  compressionRatio: 6.5
                  outputToInputSizeRatio: 1.5
                manipulations: []
                """);

        assertThat(config.resourceControl().inflightBudgetBytes()).isEqualTo(256L * 1024 * 1024);
        assertThat(config.resourceControl().decompressedBatchLimitBytes()).isEqualTo(32L * 1024 * 1024);
        assertThat(config.resourceControl().maxRecordsPerBatch()).isEqualTo(500);
        assertThat(config.resourceControl().compressionRatio()).isEqualTo(6.5);
        assertThat(config.resourceControl().outputToInputSizeRatio()).isEqualTo(1.5);
    }

    @Test
    void resourceControlAcceptsAllBinaryUnits() throws IOException {
        var config = bind("""
                resourceControl:
                  inflightBudgetBytes: 1Ti
                  decompressedBatchLimitBytes: 512B
                manipulations: []
                """);

        assertThat(config.resourceControl().inflightBudgetBytes()).isEqualTo(1L << 40);
        assertThat(config.resourceControl().decompressedBatchLimitBytes()).isEqualTo(512);
    }

    @Test
    void resourceControlRejectsRawByteCounts() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 134217728 }
                manipulations: []
                """, "binary byte size");
    }

    @Test
    void resourceControlRejectsSiUnits() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 128MB }
                manipulations: []
                """, "binary byte size");
    }

    @Test
    void resourceControlRejectsLowercaseUnits() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 128mi }
                manipulations: []
                """, "binary byte size");
    }

    @Test
    void resourceControlRejectsFractionalSizes() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 1.5Mi }
                manipulations: []
                """, "binary byte size");
    }

    @Test
    void resourceControlRejectsOverflowingSize() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 9223372036854775807Ti }
                manipulations: []
                """, "too large");
    }

    @Test
    void resourceControlRejectsZeroBudget() {
        assertBindingFails("""
                resourceControl: { inflightBudgetBytes: 0B }
                manipulations: []
                """, "inflightBudgetBytes");
    }

    @Test
    void resourceControlRejectsRatioBelowOne() {
        assertBindingFails("""
                resourceControl: { compressionRatio: 0.5 }
                manipulations: []
                """, "compressionRatio");
    }

    @Test
    void resourceControlRejectsNaNRatio() {
        assertBindingFails("""
                resourceControl: { outputToInputSizeRatio: .NaN }
                manipulations: []
                """, "outputToInputSizeRatio");
    }

    @Test
    void resourceControlRejectsUnknownKey() {
        // perConnectionBudgetBytes is deliberately not part of 0.1.0; absent means the process-wide budget only
        assertBindingFails("""
                resourceControl: { perConnectionBudgetBytes: 8Mi }
                manipulations: []
                """, "perConnectionBudgetBytes");
    }
}
