/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.List;
import java.util.Map;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

/**
 * The per-step {@code compilerDefaults} block (a sibling of {@code service:}): scope hierarchy, wholesale
 * replacement of the filter-wide entry, exactly-once initialisation per step scope and the failure modes.
 * The filter-wide wirings are exercised by {@link SchemaRegistryClientFactoryTest}; the two-scope
 * replacement semantics live here — a step binding replaces the filter-wide entry for the same compiler as a
 * unit (unrestated fields take the built-in defaults), compilers the step does not name keep the filter-wide
 * wiring, and two scopes binding identical configurations produce equal wiring tokens.
 */
class SchemaRegistryValidateCompilerDefaultsTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), TestSupport.compilers());
        registry.register(61, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private PayloadTransform configure(SchemaRegistryValidate.Config config) {
        return configure(config, client);
    }

    private static PayloadTransform configure(SchemaRegistryValidate.Config config, SchemaRegistryClient serviceClient) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                // the step-scope wirings resolve against the loaded set (via the service), never by name
                throw new IllegalStateException("the step must not resolve plugins by name: " + implementationName);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "'");
                }
                return serviceClass.cast(serviceClient);
            }
        };
        return new SchemaRegistryValidate().configure(config, context);
    }

    /** A fake context reporting a fixed name → instance map, as the runtime's plugin registry would. */
    private static ServiceInitializationContext fakeContext(Map<String, SchemaCompiler> byName) {
        return new ServiceInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                SchemaCompiler found = byName.get(implementationName);
                if (found == null) {
                    throw new IllegalStateException("no plugin named: " + implementationName);
                }
                return pluginClass.cast(found);
            }

            @Override
            public <P> java.util.Set<String> pluginImplementationNames(Class<P> pluginClass) {
                return byName.keySet();
            }
        };
    }

    private static Payload present(byte[] bytes) {
        return Payload.ofBytes(java.nio.ByteBuffer.wrap(bytes));
    }

    private static byte[] bomb() {
        return TestSupport.framed(61, TestSupport.avroNullItems(2_000_000L));
    }

    private static SchemaRegistryValidate.Config configWith(List<SchemaRegistryClientFactory.CompilerDefault> stepDefaults) {
        return new SchemaRegistryValidate.Config("registry", null, null, stepDefaults);
    }

    private static SchemaRegistryValidate.Config bombConfigWith(
                                                                List<SchemaRegistryClientFactory.CompilerDefault> stepDefaults) {
        return new SchemaRegistryValidate.Config("registry", 1000, null, stepDefaults);
    }

    private static SchemaRegistryClient clientWithWirings(MockRegistry registry, Map<String, ?> wirings) {
        return new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), TestSupport.compilers(),
                wirings);
    }

    private static SchemaRegistryClient fixtureClient(MockRegistry registry, List<SchemaCompiler> compilers) {
        return new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(compilers));
    }

    private static SchemaConformanceException stepBombFailure(PayloadTransform transform) {
        final Result<Payload> result;
        try {
            result = transform.apply(present(bomb()), PayloadContext.simple()).toCompletableFuture().get();
        }
        catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof SchemaConformanceException conformance) {
                return conformance;
            }
            return Assertions.fail("expected a SchemaConformanceException, but got " + e.getCause());
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        return Assertions.fail("expected the transform to fail with a SchemaConformanceException, but it completed with "
                + result);
    }

    private Result<Payload> stepBombValue(PayloadTransform transform) throws Exception {
        return transform.apply(present(bomb()), PayloadContext.simple()).toCompletableFuture().get();
    }

    @Test
    void stepBindingWithUnrestatedFieldTakesTheBuiltInDefaultNeverTheFilterWideValue() {
        // filter-wide binds preFlightWalk: false; the step binds the same compiler with an empty block —
        // the walk must come back on (the unrestated field takes the built-in default, never the filter-wide value)
        try (SchemaRegistryClient filterWide = clientWithWirings(registry, Map.of("AvroSchemaCompiler", new AvroSchemaCompilerConfig(false)))) {
            PayloadTransform transform = configure(bombConfigWith(List.of(
                    new SchemaRegistryClientFactory.CompilerDefault("AvroSchemaCompiler",
                            new AvroSchemaCompilerConfig(null)))),
                    filterWide);

            stepBombFailure(transform);
        }
    }

    @Test
    void stepBindingTurningTheWalkOffReplacesTheBuiltInDefault() throws Exception {
        // filter-wide binds nothing; the step's {preFlightWalk: false} disables the walk for this scope
        PayloadTransform transform = configure(bombConfigWith(List.of(
                new SchemaRegistryClientFactory.CompilerDefault("AvroSchemaCompiler",
                        new AvroSchemaCompilerConfig(false)))));

        Result<Payload> result = stepBombValue(transform);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void stepBindingRestatingTheFieldWinsOverTheFilterWideValue() {
        // filter-wide binds preFlightWalk: false; the step restates it to true — the step wins, wholesale
        try (SchemaRegistryClient filterWide = clientWithWirings(registry, Map.of("AvroSchemaCompiler", new AvroSchemaCompilerConfig(false)))) {
            PayloadTransform transform = configure(bombConfigWith(List.of(
                    new SchemaRegistryClientFactory.CompilerDefault("AvroSchemaCompiler",
                            new AvroSchemaCompilerConfig(true)))),
                    filterWide);

            stepBombFailure(transform);
        }
    }

    @Test
    void compilersTheStepDoesNotNameKeepTheFilterWideWiringAndOthersAreUntouched() throws Exception {
        // filter-wide turns the Avro walk off; the step binds only the JSON compiler — the Avro wiring is
        // untouched, so the walk stays off for this scope
        try (SchemaRegistryClient filterWide = clientWithWirings(registry, Map.of("AvroSchemaCompiler", new AvroSchemaCompilerConfig(false)))) {
            PayloadTransform transform = configure(bombConfigWith(List.of(
                    new SchemaRegistryClientFactory.CompilerDefault("JsonSchemaCompiler",
                            new JsonSchemaCompilerConfig()))),
                    filterWide);

            Result<Payload> result = stepBombValue(transform);

            Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        }
    }

    @Test
    void stepBindingByFullyQualifiedClassNameResolves() throws Exception {
        PayloadTransform transform = configure(bombConfigWith(List.of(
                new SchemaRegistryClientFactory.CompilerDefault(AvroSchemaCompiler.class.getName(),
                        new AvroSchemaCompilerConfig(false)))));

        Result<Payload> result = stepBombValue(transform);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void aStepBindingUnknownNameFailsStartupNamingTheEntryTheStepAndTheLoadedNames() {
        SchemaRegistryValidate.Config config = configWith(
                List.of(new SchemaRegistryClientFactory.CompilerDefault("NoSuchCompiler", Map.of())));

        Assertions.assertThatThrownBy(() -> configure(config))
                .isInstanceOf(PluginConfigurationException.class)
                .satisfies(e -> Assertions.assertThat(e.getMessage())
                        .contains("NoSuchCompiler")
                        .contains("step")
                        .contains("loaded schema compilers")
                        .contains("AvroSchemaCompiler")
                        .contains("JsonSchemaCompiler"));
    }

    @Test
    void aStepBindingNamingMoreThanOneLoadedCompilerFailsStartupNamingTheCandidates() {
        RecordingFixtureCompiler first = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        WiredRecordingFixtureCompiler second = new WiredRecordingFixtureCompiler("JSON", TreeType.Jackson2.INSTANCE);
        // the wired instance extends the enumerated one — a bare implementation name matches both
        try (SchemaRegistryClient both = fixtureClient(registry, List.of(first, second))) {
            SchemaRegistryValidate.Config config = configWith(
                    List.of(new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler", Map.of())));

            Assertions.assertThatThrownBy(() -> configure(config, both))
                    .isInstanceOf(PluginConfigurationException.class)
                    .satisfies(e -> Assertions.assertThat(e.getMessage())
                            .contains("RecordingFixtureCompiler")
                            .contains("more than one loaded schema compiler")
                            .contains("step")
                            .contains(RecordingFixtureCompiler.class.getName())
                            .contains(WiredRecordingFixtureCompiler.class.getName()));
        }
    }

    @Test
    void duplicateEntriesResolvingToTheSameCompilerFailStartup() {
        RecordingFixtureCompiler fixture = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        try (SchemaRegistryClient single = fixtureClient(registry, List.of(fixture))) {
            SchemaRegistryValidate.Config config = configWith(List.of(
                    new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler", Map.of()),
                    new SchemaRegistryClientFactory.CompilerDefault(RecordingFixtureCompiler.class.getName(),
                            Map.of())));

            Assertions.assertThatThrownBy(() -> configure(config, single))
                    .isInstanceOf(PluginConfigurationException.class)
                    .satisfies(e -> Assertions.assertThat(e.getMessage())
                            .contains("duplicate")
                            .contains("RecordingFixtureCompiler")
                            .contains("step")
                            .contains("loaded schema compilers"));
        }
    }

    @Test
    void anUnbindableConfigFailsStartupNamingTheEntryAndTheStep() {
        // hand-constructed with a config object the plugin's initialize rejects — through YAML this fails at
        // parse time; through a programmatic construction it fails before first use
        SchemaRegistryValidate.Config config = configWith(
                List.of(new SchemaRegistryClientFactory.CompilerDefault("AvroSchemaCompiler",
                        Map.of("preFlightWalk", "not-a-boolean"))));

        Assertions.assertThatThrownBy(() -> configure(config))
                .isInstanceOf(PluginConfigurationException.class)
                .satisfies(e -> Assertions.assertThat(e.getMessage())
                        .contains("AvroSchemaCompiler")
                        .contains("step")
                        .contains("preFlightWalk"));
    }

    @Test
    void aCreateFailureFailsStartupNamingTheEntryAndTheStep() {
        RecordingFixtureCompiler fixture = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE,
                null, "cannot build", false);
        try (SchemaRegistryClient single = fixtureClient(registry, List.of(fixture))) {
            SchemaRegistryValidate.Config config = configWith(
                    List.of(new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler", Map.of())));

            Assertions.assertThatThrownBy(() -> configure(config, single))
                    .isInstanceOf(PluginConfigurationException.class)
                    .satisfies(e -> Assertions.assertThat(e.getMessage())
                            .contains("RecordingFixtureCompiler")
                            .contains("step")
                            .contains("cannot build"));
        }
    }

    @Test
    void aNullWiringTokenFailsStartupNamingTheEntryAndTheStep() {
        RecordingFixtureCompiler fixture = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE,
                null, null, true);
        try (SchemaRegistryClient single = fixtureClient(registry, List.of(fixture))) {
            SchemaRegistryValidate.Config config = configWith(
                    List.of(new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler", Map.of())));

            Assertions.assertThatThrownBy(() -> configure(config, single))
                    .isInstanceOf(PluginConfigurationException.class)
                    .satisfies(e -> Assertions.assertThat(e.getMessage())
                            .contains("RecordingFixtureCompiler")
                            .contains("step")
                            .contains("null wiring token"));
        }
    }

    @Test
    void aBoundWiringIsInitialisedExactlyOncePerStepScope() {
        RecordingFixtureCompiler fixture = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        try (SchemaRegistryClient single = fixtureClient(registry, List.of(fixture))) {
            SchemaRegistryValidate.Config config = configWith(
                    List.of(new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler", Map.of())));

            configure(config, single);
            configure(config, single);

            Assertions.assertThat(fixture.initializeCalls.get()).isEqualTo(2);
            Assertions.assertThat(fixture.createCalls.get()).isEqualTo(2);
            // each scope built the wiring token from the same bound configuration — value-equal
            Assertions.assertThat(fixture.createTokens).hasSize(2);
            Assertions.assertThat(fixture.createTokens.get(0)).isEqualTo(fixture.createTokens.get(1));
        }
    }

    @Test
    void twoScopesBindingIdenticalConfigurationsProduceEqualWiringTokens() {
        RecordingFixtureCompiler fixture = new RecordingFixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        Map<String, SchemaCompiler> byName = Map.of(
                "RecordingFixtureCompiler", fixture,
                RecordingFixtureCompiler.class.getName(), fixture);
        Object sameBoundConfig = Map.of("preFlightWalk", false);
        org.apache.logging.log4j.core.Logger root = (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
                .getLogger(SchemaRegistryClientFactory.class);
        org.apache.logging.log4j.Level previousLevel = root.getLevel();
        root.setLevel(org.apache.logging.log4j.Level.OFF);
        try (SchemaRegistryClient wired = new SchemaRegistryClientFactory().create(
                new SchemaRegistryClientFactory.Config(java.net.URI.create(registry.baseUrl()).toString(), null, null,
                        null, null,
                        List.of(new SchemaRegistryClientFactory.CompilerDefault("RecordingFixtureCompiler",
                                sameBoundConfig))),
                fakeContext(byName))) {
            // the filter-wide wiring replaced the enumerated singleton with a wired instance in the client
            List<SchemaCompiler> resolved = wired.compilers().all();
            Assertions.assertThat(resolved).hasSize(1);
            Assertions.assertThat(resolved.get(0)).isNotSameAs(fixture);
            Assertions.assertThat(fixture.initializeCalls.get()).isEqualTo(1);

            // the step scope binds the identical configuration — the tokens must be value-equal
            configure(configWith(List.of(new SchemaRegistryClientFactory.CompilerDefault(
                    "RecordingFixtureCompiler", sameBoundConfig))), wired);

            Assertions.assertThat(fixture.createTokens).hasSize(1); // the step initialised the wired instance, not the singleton
            Assertions.assertThat(resolved.get(0)).isInstanceOf(RecordingFixtureCompiler.class);
            RecordingFixtureCompiler wiredFixture = (RecordingFixtureCompiler) resolved.get(0);
            Assertions.assertThat(wiredFixture.initializeCalls.get()).isEqualTo(1);
            Assertions.assertThat(wiredFixture.createCalls.get()).isEqualTo(1);
            Assertions.assertThat(wiredFixture.createTokens).hasSize(1);
            Assertions.assertThat(wiredFixture.createTokens.get(0)).isEqualTo(fixture.createTokens.get(0));
        }
        finally {
            root.setLevel(previousLevel != null ? previousLevel : org.apache.logging.log4j.Level.ERROR);
        }
    }

    @Test
    void compilerDefaultsListIsDefensivelyCopiedAndNullEntriesRejected() {
        List<SchemaRegistryClientFactory.CompilerDefault> mutable = new java.util.ArrayList<>();
        mutable.add(new SchemaRegistryClientFactory.CompilerDefault("AvroSchemaCompiler",
                new AvroSchemaCompilerConfig(null)));
        SchemaRegistryValidate.Config config = configWith(mutable);
        mutable.clear();
        Assertions.assertThat(config.compilerDefaults()).hasSize(1);
        Assertions.assertThatThrownBy(() -> config.compilerDefaults().add(
                new SchemaRegistryClientFactory.CompilerDefault("Other", Map.of())))
                .isInstanceOf(UnsupportedOperationException.class);
        Assertions.assertThatThrownBy(() -> {
            List<SchemaRegistryClientFactory.CompilerDefault> withNull = new java.util.ArrayList<>();
            withNull.add(null);
            configWith(withNull);
        }).isInstanceOf(NullPointerException.class);
    }

    @Test
    void absentStepBindingBindsNull() {
        SchemaRegistryValidate.Config config = new SchemaRegistryValidate.Config("registry", null, null, null);

        Assertions.assertThat(config.compilerDefaults()).isNull();
    }

    @Test
    void theFilterWideWiringIsStillTranslatedToFormatLimitsForAStepBindingNothing() throws Exception {
        // parity with the pre-existing channel, through the effective-wiring lookup: the step binds an empty
        // list, so the filter-wide wiring applies
        try (SchemaRegistryClient filterWide = clientWithWirings(registry, Map.of("AvroSchemaCompiler", new AvroSchemaCompilerConfig(false)))) {
            PayloadTransform transform = configure(bombConfigWith(List.of()), filterWide);

            Result<Payload> result = stepBombValue(transform);

            Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        }
    }
}
