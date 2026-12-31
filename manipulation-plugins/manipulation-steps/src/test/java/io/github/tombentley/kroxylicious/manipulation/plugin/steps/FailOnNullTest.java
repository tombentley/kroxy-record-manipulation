/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.FailOnNullConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code FailOnNull} presence gate: which cases fail, which pass, and how its {@code match} binds from YAML.
 */
class FailOnNullTest {

    private static PayloadTransform configure(FailOnNullConfig config) {
        return new FailOnNull().configure(config, new NoOpInitializationContext());
    }

    private static Throwable failureOf(CompletableFuture<Result<Payload>> future) {
        try {
            Result<Payload> result = future.join();
            throw new AssertionError("expected the gate to fail, but it completed with " + result);
        }
        catch (java.util.concurrent.CompletionException e) {
            return e.getCause();
        }
    }

    private static Payload present(String content) {
        return Payload.ofBytes(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static PayloadTransform configured(String yaml) throws IOException {
        JsonNode tree = ConfigParser.createObjectMapper().readTree(yaml);
        FailOnNullConfig config = ConfigParser.createObjectMapper().treeToValue(tree, FailOnNullConfig.class);
        return configure(config);
    }

    private PayloadTransform gate() {
        return configure(null);
    }

    @Test
    void theDefaultMatchFailsAnAbsentMemberPermanentlyNamingTheGate() {
        var future = gate().apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture();

        assertThat(failureOf(future))
                .isInstanceOf(PermanentTransformException.class)
                .extracting(Throwable::getMessage)
                .asString()
                .contains("FailOnNull")
                .contains("absent");
    }

    @Test
    void theDefaultMatchPassesAZeroByteMemberReferenceIdentical() {
        Payload present = present("x");

        Payload out = valueOf(gate().apply(present, PayloadContext.simple()));
        Payload emptyOut = valueOf(gate().apply(Payload.Empty.INSTANCE, PayloadContext.simple()));

        assertThat(out).isSameAs(present);
        assertThat(emptyOut).isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void matchNullAndEmptyFailsBothPresenceCases() {
        PayloadTransform gate = configure(new FailOnNullConfig(List.of("null", "empty")));

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(failureOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void matchEmptyOnlyFailsZeroByteMembersAndPassesAbsentOnes() {
        PayloadTransform gate = configure(new FailOnNullConfig(List.of("empty")));

        assertThat(failureOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOfSatisfying(PermanentTransformException.class,
                        e -> assertThat(e.getMessage()).contains("FailOnNull"));
        // the absent member is not in this gate's match set: it passes through untouched
        assertThat(valueOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple())))
                .isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void matchTokensAreCaseInsensitive() {
        PayloadTransform gate = configure(new FailOnNullConfig(List.of("NULL", "Empty")));

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(failureOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aPresentMemberNeverMatches() {
        PayloadTransform gate = configure(new FailOnNullConfig(List.of("null", "empty")));
        Payload member = present("payload");

        assertThat(valueOf(gate.apply(member, PayloadContext.simple()))).isSameAs(member);
    }

    @Test
    void anUnknownMatchTokenFailsStartupNamingTheGateAndTheToken() {
        assertThatThrownBy(() -> configure(new FailOnNullConfig(List.of("absent"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("FailOnNull")
                .hasMessageContaining("absent");
    }

    @Test
    void anEmptyMatchListFailsStartup() {
        assertThatThrownBy(() -> configure(new FailOnNullConfig(List.of())))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one");
    }

    @Test
    void anAbsentMatchConfigDefaultsToTheNullToken() {
        PayloadTransform gate = configure(new FailOnNullConfig(null));

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(valueOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple())))
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void unquotedYamlNullBindsAsTheNullToken() throws IOException {
        // the documented spelling: `match: [null]` — YAML binds the bare word to a Java null entry
        PayloadTransform gate = configured("{ match: [null] }");

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(valueOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple())))
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void unquotedYamlMatchNullAndEmptyBindAsBothTokens() throws IOException {
        PayloadTransform gate = configured("{ match: [null, empty] }");

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(failureOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aJavaNullEntryInMatchIsTheNullToken() {
        // the YAML binding path can hand us a raw list with a null entry, outside the binding machinery
        PayloadTransform gate = configure(new FailOnNullConfig(Arrays.asList(null, "empty")));

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
        assertThat(failureOf(gate.apply(Payload.Empty.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void duplicateMatchTokensAreHarmless() {
        PayloadTransform gate = configure(new FailOnNullConfig(List.of("null", "null")));

        assertThat(failureOf(gate.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture()))
                .isInstanceOf(PermanentTransformException.class);
    }

    private static Payload valueOf(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Result<Payload> result = stage.toCompletableFuture().join();
        assertThat(result).isInstanceOf(Result.Value.class);
        return ((Result.Value<Payload>) result).root();
    }

    /** A context-free initialization context; the gates resolve no services. */
    private static final class NoOpInitializationContext implements PayloadInitializationContext {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new IllegalStateException("the gates resolve no services");
        }

        @Override
        public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
            throw new IllegalStateException("the gates need no service clients");
        }
    }
}
