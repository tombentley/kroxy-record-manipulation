/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.filter.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.filter.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugins.Chain;
import io.github.tombentley.kroxylicious.manipulation.plugins.FailOnNull;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

/**
 * The composition the presence model exists for: {@code Chain[FailOnNull, Deframe, SchemaRegistryValidate, …]}
 * in an {@code ApplyTo} step. The gate fails a null member permanently, naming itself, before the deframer (or
 * its registry) ever sees the member. Runs through the real {@code ApplyTo} bridge, the real {@code Chain} and
 * the real gate and validator, wired the ways the proxy wires them.
 */
class SchemaRegistryValidateGateTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), TestSupport.compilers());
        registry.register(1, TestSupport.AVRO_SCHEMA, "AVRO");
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
                        case "Deframe" -> (P) new io.github.tombentley.kroxylicious.manipulation.frame.Deframe();
                        case "SchemaRegistryValidate" -> (P) new SchemaRegistryValidate();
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
        Chain.Step gate = new Chain.Step("FailOnNull", null);
        Chain.Step deframer = new Chain.Step("Deframe",
                new io.github.tombentley.kroxylicious.manipulation.frame.Deframe.Config(
                        "registry", "confluent", null, null, null, null));
        Chain.Step validator = new Chain.Step("SchemaRegistryValidate",
                new SchemaRegistryValidate.Config("registry", null, null, null));
        ApplyToConfig config = new ApplyToConfig(
                RecordMemberTarget.parse("recordValue"),
                new ApplyToConfig.Via("Chain", new Chain.Config(List.of(gate, deframer, validator))));
        return new ApplyTo().configure(config, context);
    }

    private static StepInput input(byte[] key, byte[] value) {
        return TestSupport.stepInput(TestSupport.keep(), TestSupport.resolved(key, value));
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
            Assertions.assertThat(cause).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException.class);
            Assertions.assertThat(cause.getMessage()).contains("FailOnNull");
            Assertions.assertThat(registry.requestCount())
                    .as("the framing check never ran — the gate failed before the validator fetched anything")
                    .isZero();
        }
    }

    @Test
    void anEmptyMemberIsNotTheGatesDefaultMatchButTheValidatorStillFailsIt() throws Exception {
        RecordTransform transform = configureValueValidationWithGate();
        // a zero-byte value transits the gate (default match: null only) and fails the deframer as non-conformant
        try {
            transform.transform(input(null, new byte[0])).toCompletableFuture().get();
            Assertions.fail("expected the validator to fail the zero-byte member");
        }
        catch (Exception e) {
            Throwable cause = unwrap(e);
            Assertions.assertThat(cause.getMessage()).contains("Deframe");
            Assertions.assertThat(registry.requestCount())
                    .as("the deframer fails zero bytes before any registry call")
                    .isZero();
        }
    }

    @Test
    void aValidFramedMemberPassesThroughTheWholeBridge() throws Exception {
        RecordTransform transform = configureValueValidationWithGate();

        StepOutcome outcome = transform.transform(
                input(null, TestSupport.framed(1, TestSupport.avroWidget("gadget", 7)))).toCompletableFuture().get();

        Assertions.assertThat(outcome).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit.class);
    }
}
