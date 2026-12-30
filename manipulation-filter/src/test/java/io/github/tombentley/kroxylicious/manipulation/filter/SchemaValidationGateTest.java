/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.Chain;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.FailOnNull;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.SchemaValidation;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ChainConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SchemaValidationConfig;

/**
 * The composition the presence model exists for: {@code Chain[FailOnNull, SchemaResolution, ReadAvro, SchemaValidation, …]}
 * in an {@code ApplyTo} step. The gate fails a null member permanently, naming itself, before the resolver (or
 * its registry) ever sees the member. Runs through the real {@code ApplyTo} bridge, the real {@code Chain} and
 * the real gate, resolver, reader and validator, wired the ways the proxy wires them.
 */
class SchemaValidationGateTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), SchemaValidationSupport.compilers());
        registry.register(1, SchemaValidationSupport.AVRO_SCHEMA, "AVRO");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private RecordTransform configureValueValidationWithGate() {
        RecordInitializationContext context = new RecordInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                if (pluginClass == PayloadTransformService.class) {
                    return switch (implementationName) {
                        case "Chain" -> (P) new Chain();
                        case "FailOnNull" -> (P) new FailOnNull();
                        case "SchemaResolution" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.frame.SchemaResolution();
                        case "ReadAvro" -> (P) new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ReadAvro();
                        case "SchemaValidation" -> (P) new SchemaValidation();
                        default -> throw new PluginConfigurationException("no plugin named '" + implementationName + "'");
                    };
                }
                throw new IllegalStateException("not used in these tests");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "'");
                }
                return serviceClass.cast(client);
            }
        };
        ChainConfig.Step gate = new ChainConfig.Step("FailOnNull", null);
        ChainConfig.Step resolver = new ChainConfig.Step("SchemaResolution",
                new io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig(
                        "confluent", "registry", null, null, null));
        ChainConfig.Step reader = new ChainConfig.Step("ReadAvro",
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.ReadAvroConfig(null, null));
        ChainConfig.Step validator = new ChainConfig.Step("SchemaValidation",
                new SchemaValidationConfig(null));
        ApplyToConfig config = new ApplyToConfig(
                RecordMemberTarget.parse("recordValue"),
                new ApplyToConfig.Via("Chain", new ChainConfig(List.of(gate, resolver, reader, validator))));
        return new ApplyTo().configure(config, context);
    }

    private static StepInput input(byte[] key, byte[] value) {
        return SchemaValidationSupport.stepInput(SchemaValidationSupport.keep(), SchemaValidationSupport.resolved(key, value));
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    @Test
    void aNullMemberFailsAtTheGateBeforeTheValidatorRuns() {
        RecordTransform transform = configureValueValidationWithGate();

        try {
            StepOutcome outcome = transform.transform(input(null, null)).toCompletableFuture().get();
            Assertions.fail("expected the gate to fail the member, but the pipeline completed with " + outcome);
        }
        catch (Exception e) {
            Throwable cause = unwrap(e);
            Assertions.assertThat(cause).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException.class);
            Assertions.assertThat(cause.getMessage()).contains("FailOnNull");
            Assertions.assertThat(registry.requestCount())
                    .as("the gate failed before the resolver fetched anything")
                    .isZero();
        }
    }

    @Test
    void anEmptyMemberIsNotTheGatesDefaultMatchButTheValidatorStillFailsIt() throws Exception {
        RecordTransform transform = configureValueValidationWithGate();
        // a zero-byte value transits the gate (default match: null only) and fails the resolver as non-conformant
        try {
            transform.transform(input(null, new byte[0])).toCompletableFuture().get();
            Assertions.fail("expected the validator to fail the zero-byte member");
        }
        catch (Exception e) {
            Throwable cause = unwrap(e);
            Assertions.assertThat(cause.getMessage()).contains("SchemaResolution");
            Assertions.assertThat(registry.requestCount())
                    .as("the resolver fails zero bytes before any registry call")
                    .isZero();
        }
    }

    @Test
    void aValidFramedMemberPassesThroughTheWholeBridge() throws Exception {
        RecordTransform transform = configureValueValidationWithGate();

        StepOutcome outcome = transform.transform(
                input(null, SchemaValidationSupport.framed(1, SchemaValidationSupport.avroWidget("gadget", 7)))).toCompletableFuture().get();

        Assertions.assertThat(outcome).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit.class);
    }
}
