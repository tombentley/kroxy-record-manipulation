/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.proxy.authentication.User;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.filter.config.CompressionTarget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Manipulation;
import io.github.tombentley.kroxylicious.manipulation.filter.config.NamedService;
import io.github.tombentley.kroxylicious.manipulation.filter.config.PrincipalMatch;
import io.github.tombentley.kroxylicious.manipulation.filter.config.RecordManipulationConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ResourceControl;
import io.github.tombentley.kroxylicious.manipulation.filter.config.StepConfig;
import io.github.tombentley.kroxylicious.manipulation.filter.config.SubjectMatch;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Then;
import io.github.tombentley.kroxylicious.manipulation.filter.config.TopicName;
import io.github.tombentley.kroxylicious.manipulation.filter.config.When;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.testplugins.EchoPayload;
import io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the compilation performed by {@link RecordManipulation#initialize}: turning each configured
 * {@link Manipulation} into a {@link CompiledManipulation}, the fail-fast rules, and the service lifecycle.
 */
class RecordManipulationTest {

    private static final Then DEFAULT_THEN = new Then(null, null, List.of(), null);

    private static RecordManipulationConfig config(Manipulation... manipulations) {
        return new RecordManipulationConfig(null, null, null, List.of(manipulations));
    }

    private static RecordManipulationConfig config(List<NamedService> services, Manipulation... manipulations) {
        return new RecordManipulationConfig(null, null, services, List.of(manipulations));
    }

    private static Manipulation manipulation(When when, Then then) {
        return new Manipulation(when, then);
    }

    private static When when(Direction direction) {
        return new When(direction, null, null);
    }

    @Test
    void compilesOneManipulationPerConfigEntry() {
        var config = config(manipulation(new When(Direction.INTO_CLUSTER, TopicName.is("orders"), null), DEFAULT_THEN),
                manipulation(new When(Direction.OUT_OF_CLUSTER, TopicName.is("payments"), null), DEFAULT_THEN));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.compiledManipulations()).hasSize(2);
    }

    @Test
    void windowSizeComesFromConfig() {
        var config = new RecordManipulationConfig(null, 7, null, List.of());

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.windowSize()).isEqualTo(7);
    }

    @Test
    void resourceControlComesFromConfigAndCreatesABudgetOfTheConfiguredSize() {
        var resourceControl = new ResourceControl(64L * 1024 * 1024, 16L * 1024 * 1024, 1234, 3.0, 1.5);
        var config = new RecordManipulationConfig(null, null, null, List.of(), resourceControl);

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.resourceControl()).isEqualTo(resourceControl);
        assertThat(init.budget().capacity()).isEqualTo(resourceControl.inflightBudgetBytes());
    }

    @Test
    void resourceControlDefaultsTo128MiWhenAbsent() {
        var config = new RecordManipulationConfig(null, null, null, List.of());

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.resourceControl().inflightBudgetBytes()).isEqualTo(ResourceControl.DEFAULT_INFLIGHT_BUDGET_BYTES);
        assertThat(init.budget().capacity()).isEqualTo(ResourceControl.DEFAULT_INFLIGHT_BUDGET_BYTES);
    }

    @Test
    void windowSizeDefaultsToFifty() {
        var config = new RecordManipulationConfig(null, null, null, List.of());

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.windowSize()).isEqualTo(RecordManipulationConfig.DEFAULT_WINDOW_SIZE);
    }

    @Test
    void emptyThenCompilesToAllKeep() {
        var config = config(manipulation(when(Direction.INTO_CLUSTER), DEFAULT_THEN));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        var compiled = init.compiledManipulations().getFirst();
        assertThat(compiled.compressionType()).isNull();
        assertThat(compiled.shiftTimestampBy()).isNull();
        assertThat(compiled.steps()).isEmpty();
        assertThat(compiled.errorPolicy().policy()).isEqualTo(ErrorPolicy.Policy.FAIL);
    }

    @Test
    void preserveCompressionCompilesToKeepSource() {
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(CompressionTarget.PRESERVE, null, List.of(), null)));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.compiledManipulations().getFirst().compressionType()).isNull();
    }

    @Test
    void explicitCompressionCompilesToTheEngineCodec() {
        assertThat(compileCompression(CompressionTarget.NONE)).isEqualTo(CompressionType.NONE);
        assertThat(compileCompression(CompressionTarget.GZIP)).isEqualTo(CompressionType.GZIP);
        assertThat(compileCompression(CompressionTarget.SNAPPY)).isEqualTo(CompressionType.SNAPPY);
        assertThat(compileCompression(CompressionTarget.LZ4)).isEqualTo(CompressionType.LZ4);
        assertThat(compileCompression(CompressionTarget.ZSTD)).isEqualTo(CompressionType.ZSTD);
    }

    private CompressionType compileCompression(CompressionTarget target) {
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(target, null, List.of(), null)));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        return init.compiledManipulations().getFirst().compressionType();
    }

    @Test
    void filterLevelOnErrorIsTheDefaultForManipulations() {
        var config = new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.RESPOND), null, null,
                List.of(manipulation(when(Direction.OUT_OF_CLUSTER), DEFAULT_THEN)));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.compiledManipulations().getFirst().errorPolicy().policy()).isEqualTo(ErrorPolicy.Policy.RESPOND);
    }

    @Test
    void manipulationOnErrorOverridesFilterDefault() {
        var config = new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.RESPOND), null, null,
                List.of(manipulation(when(Direction.OUT_OF_CLUSTER),
                        new Then(null, null, List.of(), new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH)))));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.compiledManipulations().getFirst().errorPolicy().policy()).isEqualTo(ErrorPolicy.Policy.PASSTHROUGH);
    }

    @Test
    void stepPluginsAreResolvedAndConfiguredAtStartup() {
        var context = new FakeFactoryContext().with(RecordTransformService.class, "RecordingPlugin", new RecordingPlugin());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null,
                        List.of(new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-startup-test"))), null)));

        var init = new RecordManipulation().initialize(context, config);

        var steps = init.compiledManipulations().getFirst().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.getFirst().plugin()).isEqualTo("RecordingPlugin");
        assertThat(steps.getFirst().transform()).isNotNull();
        assertThat(steps.getFirst().errorPolicy().policy()).isEqualTo(ErrorPolicy.Policy.FAIL);
        RecordingPlugin.clear("fold-startup-test");
    }

    @Test
    void multipleMatchingStepsFlattenInConfiguredOrder() {
        var context = new FakeFactoryContext().with(RecordTransformService.class, "RecordingPlugin", new RecordingPlugin());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(
                        new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-order-a")),
                        new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-order-b"))), null)));

        var init = new RecordManipulation().initialize(context, config);

        assertThat(init.compiledManipulations().getFirst().steps()).extracting(ConfiguredStep::plugin)
                .containsExactly("RecordingPlugin", "RecordingPlugin");
        RecordingPlugin.clear("fold-order-a");
        RecordingPlugin.clear("fold-order-b");
    }

    @Test
    void unknownStepPluginFailsStartup() {
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(new StepConfig("NoSuchStepPlugin", java.util.Map.of("id", "x"))), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(new FakeFactoryContext(), config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchStepPlugin")
                .hasMessageContaining("step 0");
    }

    @Test
    void stepPluginWhoseConfigureThrowsFailsStartup() {
        RecordTransformService<Object> badPlugin = new RecordTransformService<>() {
            @Override
            public RecordTransform configure(Object config, RecordInitializationContext context) {
                throw new IllegalStateException("kaboom");
            }
        };
        var context = new FakeFactoryContext().with(RecordTransformService.class, "BadPlugin", badPlugin);
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(new StepConfig("BadPlugin", java.util.Map.of())), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("BadPlugin")
                .hasMessageContaining("failed to configure");
    }

    @Test
    void stepPluginWhoseConfigureThrowsClosesStepsConfiguredEarlier() {
        RecordTransformService<Object> badPlugin = new RecordTransformService<>() {
            @Override
            public RecordTransform configure(Object config, RecordInitializationContext context) {
                throw new IllegalStateException("kaboom");
            }
        };
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "RecordingPlugin", new RecordingPlugin())
                .with(RecordTransformService.class, "BadPlugin", badPlugin);
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(
                        new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-earlier-step")),
                        new StepConfig("BadPlugin", java.util.Map.of())), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class);

        assertThat(RecordingPlugin.state("fold-earlier-step").closeCount()).isEqualTo(1);
        RecordingPlugin.clear("fold-earlier-step");
    }

    @Test
    void stepPluginReturningNullTransformFailsStartup() {
        RecordTransformService<Object> nullPlugin = new RecordTransformService<>() {
            @Override
            public RecordTransform configure(Object config, RecordInitializationContext context) {
                return null;
            }
        };
        var context = new FakeFactoryContext().with(RecordTransformService.class, "NullPlugin", nullPlugin);
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(new StepConfig("NullPlugin", java.util.Map.of())), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NullPlugin")
                .hasMessageContaining("null");
    }

    @Test
    void payloadScopePluginCannotBeAddressedDirectlyFromSteps() {
        // EchoPayload is a payload-scope (L2) plugin; steps are record-scope (L1) plugins
        var context = new FakeFactoryContext()
                .with(io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService.class, "EchoPayload", new EchoPayload());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(new StepConfig("EchoPayload", java.util.Map.of())), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("EchoPayload");
    }

    @Test
    void applyToViaAnUnknownPayloadScopePluginFailsStartup() {
        var context = new FakeFactoryContext().with(RecordTransformService.class, "ApplyTo", new ApplyTo());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(applyTo("NoSuchPayloadPlugin", java.util.Map.of("message", "x"))), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchPayloadPlugin");
    }

    @Test
    void applyToViaARecordScopePluginFailsStartup() {
        // RecordingPlugin is an L1 record-scope plugin; it is not a payload-scope step
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "ApplyTo", new ApplyTo())
                .with(RecordTransformService.class, "RecordingPlugin", new RecordingPlugin());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(applyTo("RecordingPlugin", new RecordingPlugin.Config("fold-via-l1"))), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("RecordingPlugin")
                .hasMessageContaining("payload-scope");
        RecordingPlugin.clear("fold-via-l1");
    }

    @Test
    void applyToViaAPayloadScopePluginIsConfiguredAtStartup() {
        var context = new FakeFactoryContext()
                .with(RecordTransformService.class, "ApplyTo", new ApplyTo())
                .with(io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService.class, "EchoPayload", new EchoPayload());
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(applyTo("EchoPayload", new EchoPayload.Config())), null)));

        var init = new RecordManipulation().initialize(context, config);

        var steps = init.compiledManipulations().getFirst().steps();
        assertThat(steps).hasSize(1);
        assertThat(steps.getFirst().transform()).isNotNull();
    }

    @Test
    void initCloseClosesTheConfiguredStepTransforms() {
        var context = new FakeFactoryContext().with(RecordTransformService.class, "RecordingPlugin", new RecordingPlugin());
        var recordManipulation = new RecordManipulation();
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(
                        new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-close-a")),
                        new StepConfig("RecordingPlugin", new RecordingPlugin.Config("fold-close-b"))), null)));
        var init = recordManipulation.initialize(context, config);

        recordManipulation.close(init);

        assertThat(RecordingPlugin.state("fold-close-a").closeCount()).isEqualTo(1);
        assertThat(RecordingPlugin.state("fold-close-b").closeCount()).isEqualTo(1);
        RecordingPlugin.clear("fold-close-a");
        RecordingPlugin.clear("fold-close-b");
    }

    private static StepConfig applyTo(String viaPlugin, Object viaConfig) {
        return new StepConfig("ApplyTo", new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new ApplyToConfig.Via(viaPlugin, viaConfig)));
    }

    @Test
    void dropPolicyIsRejectedForProduceDirection() {
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, null, List.of(), new ErrorPolicy(ErrorPolicy.Policy.DROP))));

        assertThatThrownBy(() -> new RecordManipulation().initialize(new FakeFactoryContext(), config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("drop");
    }

    @Test
    void dropPolicyIsRejectedForProduceDirectionEvenWithFilterDefault() {
        var config = new RecordManipulationConfig(new ErrorPolicy(ErrorPolicy.Policy.DROP), null, null,
                List.of(manipulation(when(Direction.INTO_CLUSTER), DEFAULT_THEN)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(new FakeFactoryContext(), config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("drop");
    }

    @Test
    void dropPolicyIsAcceptedForFetchDirection() {
        var config = config(manipulation(when(Direction.OUT_OF_CLUSTER),
                new Then(null, null, List.of(), new ErrorPolicy(ErrorPolicy.Policy.DROP))));

        var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

        assertThat(init.compiledManipulations().getFirst().errorPolicy().policy()).isEqualTo(ErrorPolicy.Policy.DROP);
    }

    @Test
    void respondPassthroughAndFailAreAcceptedForBothDirections() {
        for (var direction : Direction.values()) {
            for (var policy : List.of(ErrorPolicy.Policy.RESPOND, ErrorPolicy.Policy.PASSTHROUGH, ErrorPolicy.Policy.FAIL)) {
                var config = config(manipulation(when(direction),
                        new Then(null, null, List.of(), new ErrorPolicy(policy))));

                var init = new RecordManipulation().initialize(new FakeFactoryContext(), config);

                assertThat(init.compiledManipulations().getFirst().errorPolicy().policy())
                        .as("direction %s with policy %s", direction, policy)
                        .isEqualTo(policy);
            }
        }
    }

    @Test
    void subMillisecondShiftIsRejected() {
        var config = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, Duration.ofNanos(1_500), List.of(), null)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(new FakeFactoryContext(), config))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("sub-millisecond");
    }

    @Test
    void wholeMillisecondAndNegativeShiftsAreAccepted() {
        var whole = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, Duration.ofMillis(1500), List.of(), null)));
        var negative = config(manipulation(when(Direction.INTO_CLUSTER),
                new Then(null, Duration.ofMinutes(-5), List.of(), null)));

        assertThat(new RecordManipulation().initialize(new FakeFactoryContext(), whole).compiledManipulations()).hasSize(1);
        assertThat(new RecordManipulation().initialize(new FakeFactoryContext(), negative).compiledManipulations()).hasSize(1);
    }

    @Test
    void compilesExactTopicMatcher() {
        var matcher = compiledTopicMatcher(TopicName.is("orders"));

        assertThat(matcher.test("orders")).isTrue();
        assertThat(matcher.test("orders-eu")).isFalse();
        assertThat(matcher.test(null)).isFalse();
    }

    @Test
    void compilesTopicSetMatcher() {
        var matcher = compiledTopicMatcher(TopicName.isIn(Set.of("orders", "payments")));

        assertThat(matcher.test("orders")).isTrue();
        assertThat(matcher.test("payments")).isTrue();
        assertThat(matcher.test("audit")).isFalse();
        assertThat(matcher.test(null)).isFalse();
    }

    @Test
    void compilesTopicRegexMatcher() {
        var matcher = compiledTopicMatcher(TopicName.matches("orders-.*"));

        assertThat(matcher.test("orders-eu")).isTrue();
        assertThat(matcher.test("payments")).isFalse();
        assertThat(matcher.test(null)).isFalse();
    }

    @Test
    void matchesAllTopicsWhenInTopicOmitted() {
        var matcher = compiledTopicMatcher(null);

        assertThat(matcher.test("anything")).isTrue();
        assertThat(matcher.test(null)).isTrue();
    }

    private static java.util.function.Predicate<String> compiledTopicMatcher(TopicName inTopic) {
        var config = config(manipulation(new When(Direction.INTO_CLUSTER, inTopic, null), DEFAULT_THEN));
        return new RecordManipulation().initialize(new FakeFactoryContext(), config).compiledManipulations().getFirst().topicMatcher();
    }

    @Test
    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    void compilesPrincipalNameMatcher() {
        var subjectMatch = new SubjectMatch(PrincipalMatch.is(User.class.getName(), "alice"));

        var guard = compiledSubjectGuard(subjectMatch);

        assertThat(guard.test(new Subject(Set.of(new User("alice"))))).isTrue();
        assertThat(guard.test(new Subject(Set.of(new User("eve"))))).isFalse();
        assertThat(guard.test(new Subject(Set.of()))).isFalse();
        assertThat(guard.test(Subject.anonymous())).isFalse();
    }

    @Test
    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    void compilesPrincipalSetMatcher() {
        var subjectMatch = new SubjectMatch(PrincipalMatch.isIn(User.class.getName(), Set.of("alice", "bob")));

        var guard = compiledSubjectGuard(subjectMatch);

        assertThat(guard.test(new Subject(Set.of(new User("alice"))))).isTrue();
        assertThat(guard.test(new Subject(Set.of(new User("bob"))))).isTrue();
        assertThat(guard.test(new Subject(Set.of(new User("eve"))))).isFalse();
    }

    @Test
    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    void compilesPrincipalRegexMatcher() {
        var subjectMatch = new SubjectMatch(PrincipalMatch.matches(User.class.getName(), "(alice|bob)"));

        var guard = compiledSubjectGuard(subjectMatch);

        assertThat(guard.test(new Subject(Set.of(new User("alice"))))).isTrue();
        assertThat(guard.test(new Subject(Set.of(new User("eve"))))).isFalse();
    }

    @Test
    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    void principalMatcherIsTypeSensitive() {
        var subjectMatch = new SubjectMatch(PrincipalMatch.is("com.example.NotAUser", "alice"));

        assertThat(compiledSubjectGuard(subjectMatch).test(new Subject(Set.of(new User("alice"))))).isFalse();
    }

    @Test
    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    void matchesAllSubjectsWhenClientSubjectOmitted() {
        var guard = compiledSubjectGuard(null);

        assertThat(guard.test(Subject.anonymous())).isTrue();
        assertThat(guard.test(new Subject(Set.of(new User("alice"))))).isTrue();
    }

    @SuppressWarnings("removal") // proxy Subject is deprecated-for-removal in 0.25.x
    private static java.util.function.Predicate<io.kroxylicious.identity.Identity> compiledSubjectGuard(SubjectMatch clientSubject) {
        var config = config(manipulation(new When(Direction.INTO_CLUSTER, null, clientSubject), DEFAULT_THEN));
        return new RecordManipulation().initialize(new FakeFactoryContext(), config).compiledManipulations().getFirst().subjectGuard();
    }

    @Test
    void duplicateServiceNamesAreRejected() {
        var services = List.of(new NamedService("registry", "TestServiceFactory", new TestServiceFactory.Config("a", false)),
                new NamedService("registry", "TestServiceFactory", new TestServiceFactory.Config("b", false)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(new FakeFactoryContext(), config(services)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("Duplicate service names");
    }

    @Test
    void serviceCreationFailureClosesAlreadyCreatedServices() {
        var factory = new RecordingServiceFactory();
        var context = new FakeFactoryContext().with(ServiceFactory.class, "TestServiceFactory", factory);
        var services = List.of(new NamedService("registry", "TestServiceFactory", new TestServiceFactory.Config("a", false)),
                new NamedService("broken", "TestServiceFactory", new TestServiceFactory.Config("b", true)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config(services)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("boom");

        assertThat(factory.created).hasSize(1);
        assertThat(factory.created.getFirst().closed()).isTrue();
    }

    @Test
    void unknownServiceTypePropagatesAndCreatesNothing() {
        var context = new FakeFactoryContext(); // nothing registered
        var services = List.of(new NamedService("registry", "DoesNotExistServiceType", new TestServiceFactory.Config("a", false)));

        assertThatThrownBy(() -> new RecordManipulation().initialize(context, config(services)))
                .isInstanceOf(UnknownPluginInstanceException.class);
    }

    @Test
    void closeClosesAllServices() {
        var factory = new RecordingServiceFactory();
        var context = new FakeFactoryContext().with(ServiceFactory.class, "TestServiceFactory", factory);
        var services = List.of(new NamedService("first", "TestServiceFactory", new TestServiceFactory.Config("a", false)),
                new NamedService("second", "TestServiceFactory", new TestServiceFactory.Config("b", false)));
        var config = config(services);
        var recordManipulation = new RecordManipulation();
        var init = recordManipulation.initialize(context, config);

        recordManipulation.close(init);

        assertThat(factory.created).hasSize(2);
        assertThat(factory.created).allMatch(TestServiceFactory.Service::closed);
    }

    @Test
    void serviceReceivesAContextThatDelegatesToTheRuntimeRegistry() {
        var factory = new RecordingServiceFactory();
        var plugin = new SomeEnumeratedPlugin();
        var context = new FakeFactoryContext()
                .with(ServiceFactory.class, "TestServiceFactory", factory)
                .with(EnumeratedPlugin.class, "SomeEnumeratedPlugin", plugin)
                .with(EnumeratedPlugin.class, "io.example.SomeEnumeratedPlugin", plugin);
        var services = List.of(new NamedService("registry", "TestServiceFactory", new TestServiceFactory.Config("a", false)));

        new RecordManipulation().initialize(context, config(services));

        assertThat(factory.lastContext).isNotNull();
        assertThat(factory.lastContext.pluginInstance(EnumeratedPlugin.class, "SomeEnumeratedPlugin")).isSameAs(plugin);
        assertThat(factory.lastContext.pluginImplementationNames(EnumeratedPlugin.class))
                .containsExactlyInAnyOrder("SomeEnumeratedPlugin", "io.example.SomeEnumeratedPlugin");
    }

    @Test
    void serviceContextUnknownPluginNameThrows() {
        var factory = new RecordingServiceFactory();
        var context = new FakeFactoryContext().with(ServiceFactory.class, "TestServiceFactory", factory);
        var services = List.of(new NamedService("registry", "TestServiceFactory", new TestServiceFactory.Config("a", false)));

        new RecordManipulation().initialize(context, config(services));

        assertThatThrownBy(() -> factory.lastContext.pluginInstance(EnumeratedPlugin.class, "Nope"))
                .isInstanceOf(UnknownPluginInstanceException.class);
    }

    @Test
    void createFilterReturnsAFilter() {
        var context = new FakeFactoryContext();
        var recordManipulation = new RecordManipulation();
        var init = recordManipulation.initialize(context, config());

        assertThat(recordManipulation.createFilter(context, init)).isNotNull();
    }

    /**
     * A plugin type a named service can enumerate through its {@link ServiceInitializationContext}.
     */
    private interface EnumeratedPlugin {
    }

    private static final class SomeEnumeratedPlugin implements EnumeratedPlugin {
    }

    /**
     * A {@link ServiceFactory} that records the services it creates; used to assert lifecycle behaviour
     * without any I/O. It also records the {@link ServiceInitializationContext} it received, so tests can
     * assert what the filter passes in.
     */
    private static final class RecordingServiceFactory
            implements ServiceFactory<TestServiceFactory.Config, TestServiceFactory.Service> {

        private final List<TestServiceFactory.Service> created = new ArrayList<>();
        private ServiceInitializationContext lastContext;

        @Override
        public TestServiceFactory.Service create(TestServiceFactory.Config config, ServiceInitializationContext context) {
            if (config.failOnCreate()) {
                throw new IllegalStateException("boom (url=" + config.url() + ")");
            }
            lastContext = context;
            var service = new TestServiceFactory.Service(config);
            created.add(service);
            return service;
        }
    }
}
