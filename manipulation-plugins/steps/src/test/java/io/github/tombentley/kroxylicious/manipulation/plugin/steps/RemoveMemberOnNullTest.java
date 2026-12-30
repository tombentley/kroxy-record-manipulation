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

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.RemoveMemberOnNullConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code RemoveMemberOnNull} presence gate: which cases complete with {@code Result.Clear}, which pass, and
 * how its {@code match} binds from YAML.
 */
class RemoveMemberOnNullTest {

    private static PayloadTransform configure(RemoveMemberOnNullConfig config) {
        return new RemoveMemberOnNull().configure(config, new NoOpInitializationContext());
    }

    private static Payload present(String content) {
        return Payload.ofBytes(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static PayloadTransform configured(String yaml) throws IOException {
        JsonNode tree = ConfigParser.createObjectMapper().readTree(yaml);
        RemoveMemberOnNullConfig config = ConfigParser.createObjectMapper().treeToValue(tree,
                RemoveMemberOnNullConfig.class);
        return configure(config);
    }

    private PayloadTransform gate() {
        return configure(null);
    }

    private static Result<Payload> apply(PayloadTransform gate, Payload member) {
        return gate.apply(member, PayloadContext.simple()).toCompletableFuture().join();
    }

    @Test
    void theDefaultMatchEndsAnAbsentMemberAsClear() {
        Result<Payload> result = apply(gate(), Payload.Null.INSTANCE);

        assertThat(result).isInstanceOf(Result.Clear.class);
    }

    @Test
    void theDefaultMatchPassesPresentAndEmptyMembersReferenceIdentical() {
        Payload member = present("x");

        assertThat(((Result.Value<Payload>) apply(gate(), member)).root()).isSameAs(member);
        assertThat(((Result.Value<Payload>) apply(gate(), Payload.Empty.INSTANCE)).root())
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void matchNullAndEmptyClearsBothPresenceCases() {
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(List.of("null", "empty")));

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(apply(gate, Payload.Empty.INSTANCE)).isInstanceOf(Result.Clear.class);
    }

    @Test
    void matchEmptyOnlyClearsZeroByteMembersAndPassesAbsentOnes() {
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(List.of("empty")));

        assertThat(apply(gate, Payload.Empty.INSTANCE)).isInstanceOf(Result.Clear.class);
        // the absent member is not in this gate's match set: it passes through untouched
        assertThat(((Result.Value<Payload>) apply(gate, Payload.Null.INSTANCE)).root())
                .isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void matchTokensAreCaseInsensitive() {
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(List.of("NULL", "EMPTY")));

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(apply(gate, Payload.Empty.INSTANCE)).isInstanceOf(Result.Clear.class);
    }

    @Test
    void aPresentMemberNeverMatches() {
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(List.of("null", "empty")));
        Payload member = present("payload");

        assertThat(((Result.Value<Payload>) apply(gate, member)).root()).isSameAs(member);
    }

    @Test
    void anUnknownMatchTokenFailsStartupNamingTheGateAndTheToken() {
        assertThatThrownBy(() -> configure(new RemoveMemberOnNullConfig(List.of("absent"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("RemoveMemberOnNull")
                .hasMessageContaining("absent");
    }

    @Test
    void anEmptyMatchListFailsStartup() {
        assertThatThrownBy(() -> configure(new RemoveMemberOnNullConfig(List.of())))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one");
    }

    @Test
    void anAbsentMatchConfigDefaultsToTheNullToken() {
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(null));

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(((Result.Value<Payload>) apply(gate, Payload.Empty.INSTANCE)).root())
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void unquotedYamlNullBindsAsTheNullToken() throws IOException {
        // the documented spelling: `match: [null]` — YAML binds the bare word to a Java null entry
        PayloadTransform gate = configured("{ match: [null] }");

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(((Result.Value<Payload>) apply(gate, Payload.Empty.INSTANCE)).root())
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void unquotedYamlMatchNullAndEmptyBindAsBothTokens() throws IOException {
        PayloadTransform gate = configured("{ match: [null, empty] }");

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(apply(gate, Payload.Empty.INSTANCE)).isInstanceOf(Result.Clear.class);
    }

    @Test
    void aJavaNullEntryInMatchIsTheNullToken() {
        // the YAML binding path can hand us a raw list with a null entry, outside the binding machinery
        PayloadTransform gate = configure(new RemoveMemberOnNullConfig(Arrays.asList(null, "empty")));

        assertThat(apply(gate, Payload.Null.INSTANCE)).isInstanceOf(Result.Clear.class);
        assertThat(apply(gate, Payload.Empty.INSTANCE)).isInstanceOf(Result.Clear.class);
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
