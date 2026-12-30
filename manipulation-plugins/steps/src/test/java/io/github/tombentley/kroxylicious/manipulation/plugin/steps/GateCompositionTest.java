/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.config.ConfigParser;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ChainConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.FailOnNullConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SynthesizeIfNullConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The presence gates as chain links: attribution of a gate's failure, {@code Result.Clear} short-circuiting the
 * remaining links without failing anything, and the composition order — plugins are the composition mechanism, so
 * the order of the steps is the policy.
 */
class GateCompositionTest {

    private static List<String> journal;

    @BeforeEach
    void resetJournal() {
        journal = new ArrayList<>();
    }

    private static PayloadInitializationContext payloadContext(Map<String, PayloadTransformService<?>> plugins) {
        return new PayloadInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                Object found = plugins.get(implementationName);
                if (found == null || !pluginClass.isInstance(found)) {
                    throw new IllegalStateException("Unknown " + pluginClass.getSimpleName() + " for '"
                            + implementationName + "'");
                }
                return (P) found;
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new IllegalStateException("no service clients in this test");
            }
        };
    }

    private static Map<String, PayloadTransformService<?>> gatesAndLinks() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("FailOnNull", new FailOnNull());
        plugins.put("RemoveMemberOnNull", new RemoveMemberOnNull());
        plugins.put("SynthesizeIfNull", new SynthesizeIfNull());
        plugins.put("AppendA", new Append("a"));
        plugins.put("PresenceValidator", new PresenceValidator());
        return plugins;
    }

    private static PayloadTransform chain(Map<String, PayloadTransformService<?>> plugins, ChainConfig.Step... steps) {
        return new Chain().configure(new ChainConfig(List.of(steps)), payloadContext(plugins));
    }

    private static Payload payload(String content) {
        return Payload.ofBytes(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static Result<Payload> apply(PayloadTransform transform, Payload member) {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().join();
    }

    private static Throwable findCause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (type.isInstance(cur)) {
                return cur;
            }
        }
        return null;
    }

    @Test
    void aGateFailureInsideAChainNamesTheGateAndTheStepIndex() {
        PayloadTransform transform = chain(gatesAndLinks(), new ChainConfig.Step("FailOnNull", null));

        assertThatThrownBy(() -> apply(transform, Payload.Null.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class))
                        .extracting(Throwable::getMessage)
                        .asString()
                        .contains("chain step 1 ('FailOnNull')")
                        .contains("FailOnNull"));
    }

    @Test
    void aFailOnNullGateAbortsTheChainBeforeLaterStepsRun() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("FailOnNull", null), new ChainConfig.Step("AppendA", null));

        assertThatThrownBy(() -> apply(transform, Payload.Null.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class)).isNotNull());
        assertThat(journal).isEmpty();
    }

    @Test
    void aFailOnNullGateWithAnEmptyMatchFailsAZeroByteMemberInsideAChain() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("FailOnNull", new FailOnNullConfig(List.of("null", "empty"))),
                new ChainConfig.Step("AppendA", null));

        assertThatThrownBy(() -> apply(transform, Payload.Empty.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class))
                        .extracting(Throwable::getMessage)
                        .asString()
                        .contains("chain step 1 ('FailOnNull')"));
        assertThat(journal).isEmpty();
    }

    @Test
    void aClearFromRemoveMemberOnNullShortCircuitsTheChainAndIsNotAnError() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("RemoveMemberOnNull", null), new ChainConfig.Step("AppendA", null));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        assertThat(result).isInstanceOf(Result.Clear.class);
        assertThat(journal).as("the step after a Clear is not invoked").isEmpty();
    }

    @Test
    void aClearMidChainShortCircuitsOnlyTheRemainingSteps() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("AppendA", null), new ChainConfig.Step("RemoveMemberOnNull", null),
                new ChainConfig.Step("AppendA", null));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        assertThat(result).isInstanceOf(Result.Clear.class);
        assertThat(journal).containsExactly("append-a");
    }

    @Test
    void removeMemberOnNullBeforeFailOnNullYieldsClearNotFailure() {
        // plugin order is the policy: the clear gate runs first, so the failure gate never sees the member
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("RemoveMemberOnNull", null), new ChainConfig.Step("FailOnNull", null));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        assertThat(result).isInstanceOf(Result.Clear.class);
    }

    @Test
    void failOnNullBeforeRemoveMemberOnNullYieldsFailureNotClear() {
        // and the other way around: the failure gate runs first, so the member fails before any Clear
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("FailOnNull", null), new ChainConfig.Step("RemoveMemberOnNull", null));

        assertThatThrownBy(() -> apply(transform, Payload.Null.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class))
                        .extracting(Throwable::getMessage)
                        .asString()
                        .contains("chain step 1 ('FailOnNull')"));
    }

    @Test
    void aSynthesizedValueFlowsIntoDownstreamStepsAsPresentBytes() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("SynthesizeIfNull", new SynthesizeIfNullConfig("backfill", null)),
                new ChainConfig.Step("PresenceValidator", null), new ChainConfig.Step("AppendA", null));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        assertThat(result).isInstanceOf(Result.Value.class);
        Payload out = ((Result.Value<Payload>) result).root();
        assertThat(out).isInstanceOf(Payload.Bytes.class);
        ByteBuffer bytes = out.bytes();
        byte[] content = new byte[bytes.remaining()];
        bytes.get(content);
        assertThat(new String(content, StandardCharsets.UTF_8)).isEqualTo("backfill" + "a");
        assertThat(journal).containsExactly("presence-validator", "append-a");
    }

    @Test
    void aSynthesizeGateDoesNotRewriteAnExistingMember() {
        PayloadTransform transform = chain(gatesAndLinks(),
                new ChainConfig.Step("SynthesizeIfNull", new SynthesizeIfNullConfig("backfill", null)),
                new ChainConfig.Step("PresenceValidator", null));
        Payload member = payload("existing");

        Result<Payload> result = apply(transform, member);

        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
        assertThat(journal).containsExactly("presence-validator");
    }

    @Test
    void aSynthesizedValueFlowsThroughAShippedTestPlugin() {
        // integration via the shipped test plugins: the synthesized member reaches a real payload-scope
        // plugin (UpperCasePayload), which writes transformed bytes — not the absent case
        Map<String, PayloadTransformService<?>> plugins = gatesAndLinks();
        plugins.put("UpperCasePayload", new io.github.tombentley.kroxylicious.manipulation.testplugins.UpperCasePayload());
        PayloadTransform transform = chain(plugins,
                new ChainConfig.Step("SynthesizeIfNull", new SynthesizeIfNullConfig("backfill", null)),
                new ChainConfig.Step("UpperCasePayload", null));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        Payload out = ((Result.Value<Payload>) result).root();
        ByteBuffer bytes = out.bytes();
        byte[] content = new byte[bytes.remaining()];
        bytes.get(content);
        assertThat(new String(content, StandardCharsets.UTF_8)).isEqualTo("BACKFILL");
    }

    @Test
    void aValidatorShapedDownstreamStepFailsWithoutASynthesisGateAndPassesWithOne() {
        // the SchemaValidation shape: a downstream step that rejects members it cannot chew on; without
        // a synthesis gate for the absent member, the chain fails; with one, it passes
        PayloadTransform withoutGate = chain(gatesAndLinks(), new ChainConfig.Step("PresenceValidator", null));
        PayloadTransform withGate = chain(gatesAndLinks(),
                new ChainConfig.Step("SynthesizeIfNull", new SynthesizeIfNullConfig("backfill", null)),
                new ChainConfig.Step("PresenceValidator", null));

        assertThatThrownBy(() -> apply(withoutGate, Payload.Null.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class))
                        .extracting(Throwable::getMessage)
                        .asString()
                        .contains("chain step 1 ('PresenceValidator')"));
        assertThat(apply(withGate, Payload.Null.INSTANCE)).isInstanceOf(Result.Value.class);
    }

    @Test
    void yamlBindsGateStepsInsideAChainIncludingUnquotedNull() throws Exception {
        // the configuration spelling the plan documents: gates inside a Chain, `match: [null]` unquoted.
        // YAML binding resolves nested plugins via the SPI registry, so the steps are the shipped gates.
        var mapper = ConfigParser.createObjectMapper();
        JsonNode tree = mapper.readTree("""
                steps:
                  - plugin: FailOnNull
                    config: { match: [null] }
                """);
        ChainConfig config = mapper.treeToValue(tree, ChainConfig.class);
        PayloadTransform transform = new Chain().configure(config, payloadContext(gatesAndLinks()));

        assertThatThrownBy(() -> apply(transform, Payload.Null.INSTANCE))
                .satisfies(e -> assertThat(findCause(e, PermanentTransformException.class))
                        .extracting(Throwable::getMessage)
                        .asString()
                        .contains("chain step 1 ('FailOnNull')"));
    }

    @Test
    void yamlBindsASynthesizeGateAndAFailGateTogetherInsideAChain() throws Exception {
        // synthesis makes the member present, so the downstream fail-gate has nothing to fail on: order is the policy
        var mapper = ConfigParser.createObjectMapper();
        JsonNode tree = mapper.readTree("""
                steps:
                  - plugin: SynthesizeIfNull
                    config: { value: backfill }
                  - plugin: FailOnNull
                    config: { match: [null] }
                """);
        ChainConfig config = mapper.treeToValue(tree, ChainConfig.class);
        PayloadTransform transform = new Chain().configure(config, payloadContext(gatesAndLinks()));

        Result<Payload> result = apply(transform, Payload.Null.INSTANCE);

        Payload out = ((Result.Value<Payload>) result).root();
        assertThat(out).isInstanceOf(Payload.Bytes.class);
        ByteBuffer bytes = out.bytes();
        byte[] content = new byte[bytes.remaining()];
        bytes.get(content);
        assertThat(new String(content, StandardCharsets.UTF_8)).isEqualTo("backfill");
    }

    /**
     * Appends a fixed suffix to the bytes; journals "append-<id>". Presence-tolerant like a well-behaved
     * payload-scope step: a non-byte-carrying member passes through unchanged (still journalled).
     */
    private static final class Append implements PayloadTransformService<Object> {
        private final String id;

        private Append(String id) {
            this.id = id;
        }

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> {
                journal.add("append-" + id);
                if (member instanceof Payload.Null || member instanceof Payload.Empty) {
                    return CompletableFuture.completedFuture(Result.value(member));
                }
                ByteBuffer bytes = member.bytes();
                byte[] in = new byte[bytes.remaining()];
                bytes.get(in);
                byte[] suffix = id.getBytes(StandardCharsets.UTF_8);
                byte[] out = java.util.Arrays.copyOf(in, in.length + suffix.length);
                System.arraycopy(suffix, 0, out, in.length, suffix.length);
                return CompletableFuture.completedFuture(Result.value(Payload.ofBytes(ByteBuffer.wrap(out))));
            };
        }
    }

    /**
     * The downstream-validator shape: requires a byte-carrying member, fails permanently otherwise. Stands in
     * for a SchemaValidation-style step until the format-extraction plan lands; journals "presence-validator".
     */
    private static final class PresenceValidator implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> {
                journal.add("presence-validator");
                if (!(member instanceof Payload.Null) && !(member instanceof Payload.Empty)) {
                    return CompletableFuture.completedFuture(Result.value(member));
                }
                return CompletableFuture.failedFuture(
                        new PermanentTransformException("PresenceValidator: the member is not present"));
            };
        }
    }
}
