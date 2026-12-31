/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonPatchApplicationConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonPropertyDeletionConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication.JsonPatchApplication;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.propertydeletion.JsonPropertyDeletion;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ChainConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code Chain} composite payload-scope step: ordering, short-circuit-on-first-failure, case-preserving
 * failure attribution, the cycle guard, and the zero-marshalling property (a tree-carried payload threads
 * through tag-compatible links without re-encoding).
 */
class ChainTest {

    private static List<String> journal;
    private static List<String> closeJournal;

    @BeforeEach
    void resetJournals() {
        journal = new ArrayList<>();
        closeJournal = new ArrayList<>();
        TreeProbe.capturedTree.set(null);
    }

    private static PayloadInitializationContext payloadContext(Map<String, PayloadTransformService<?>> plugins) {
        return new PayloadInitializationContext() {
            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                Object found = plugins.get(implementationName);
                if (found == null || !pluginClass.isInstance(found)) {
                    throw new IllegalStateException("Unknown " + pluginClass.getSimpleName() + " for '" + implementationName + "'");
                }
                return (P) found;
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new IllegalStateException("no service clients in this test");
            }
        };
    }

    private static PayloadTransform configure(ChainConfig config, Map<String, PayloadTransformService<?>> plugins) {
        return new Chain().configure(config, payloadContext(plugins));
    }

    private static Throwable findCause(Throwable t, Class<?> type) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (type.isInstance(cur)) {
                return cur;
            }
        }
        return null;
    }

    private static void assertFailsWith(java.util.concurrent.CompletableFuture<?> future,
                                        Class<? extends Throwable> type, String... fragments) {
        assertThatThrownBy(future::join).satisfies(e -> {
            Throwable found = findCause(e, type);
            assertThat(found).as("a cause of type %s within %s", type.getName(), e).isNotNull();
            for (String fragment : fragments) {
                assertThat(found.getMessage()).contains(fragment);
            }
        });
    }

    private static Payload payload(String content) {
        return Payload.ofBytes(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static String stringOf(Payload payload) {
        ByteBuffer bytes = payload.bytes();
        byte[] out = new byte[bytes.remaining()];
        bytes.get(out);
        return new String(out, StandardCharsets.UTF_8);
    }

    private static Payload payloadOf(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Result<Payload> result = stage.toCompletableFuture().join();
        assertThat(result).isInstanceOf(Result.Value.class);
        return ((Result.Value<Payload>) result).root();
    }

    private static PayloadTransform configureChain(List<ChainConfig.Step> steps, Map<String, PayloadTransformService<?>> plugins) {
        return configure(new ChainConfig(steps), plugins);
    }

    private static Map<String, PayloadTransformService<?>> standardLinks() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("AppendA", new Append("a"));
        plugins.put("AppendB", new Append("b"));
        return plugins;
    }

    // --- the happy path: order, threading, identity ---

    @Test
    void childrenRunSequentiallyInConfiguredOrder() {
        PayloadTransform chain = configureChain(
                List.of(new ChainConfig.Step("AppendA", null), new ChainConfig.Step("AppendB", null)), standardLinks());

        Payload out = payloadOf(chain.apply(payload("x"), PayloadContext.simple()));

        assertThat(journal).containsExactly("append-a", "append-b");
        assertThat(stringOf(out)).isEqualTo("xab");
    }

    @Test
    void aPayloadNoChildChangesIsReturnedReferenceIdentical() {
        Map<String, PayloadTransformService<?>> plugins = Map.of("Echo", new Echo());
        PayloadTransform chain = configure(new ChainConfig(List.of(new ChainConfig.Step("Echo", null),
                new ChainConfig.Step("Echo", null))), plugins);
        Payload in = payload("x");

        Payload out = payloadOf(chain.apply(in, PayloadContext.simple()));

        assertThat(out).isSameAs(in);
    }

    @Test
    void childrenSeeTheSameContext() {
        AtomicReference<PayloadContext> seen = new AtomicReference<>();
        Map<String, PayloadTransformService<?>> plugins = Map.of("Probe", new Probe(seen));
        PayloadTransform chain = configure(new ChainConfig(List.of(new ChainConfig.Step("Probe", null))), plugins);
        PayloadContext context = PayloadContext.simple();

        chain.apply(payload("x"), context).toCompletableFuture().join();

        assertThat(seen.get()).isSameAs(context);
    }

    // --- first failure aborts; the case is preserved; attribution names the step ---

    @Test
    void aTemporaryFailureKeepsItsCaseAndAbortsLaterSteps() {
        RuntimeException temporary = new TemporaryTransformException("registry down");
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("AppendA", new Append("a"));
        plugins.put("Exploding", new Exploding(temporary, false));
        plugins.put("AppendB", new Append("b"));
        PayloadTransform chain = configureChain(
                List.of(new ChainConfig.Step("AppendA", null), new ChainConfig.Step("Exploding", null), new ChainConfig.Step("AppendB", null)),
                plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, TemporaryTransformException.class, "chain step 2 ('Exploding')", "registry down");
        assertThat(journal).containsExactly("append-a", "explode");
    }

    @Test
    void aPermanentFailureKeepsItsCase() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new PermanentTransformException("bad payload"), false));
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('Exploding')");
    }

    @Test
    void anUnknownRuntimeExceptionBecomesPermanent() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new IllegalStateException("boom"), false));
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('Exploding')", "boom");
    }

    @Test
    void anAsyncFailureIsCasePreservedAndAttributed() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new TemporaryTransformException("timeout"), true));
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, TemporaryTransformException.class, "chain step 1 ('Exploding')");
    }

    @Test
    void aChildReturningANullStageFailsTheMemberPermanently() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "NullStage", new NullStage());
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("NullStage", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('NullStage')", "null stage");
    }

    @Test
    void aChildCompletingWithANullResultFailsTheMemberPermanently() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "NullResult", new NullResult());
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("NullResult", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('NullResult')", "null result");
    }

    // --- startup: resolution, configuration, the cycle guard ---

    @Test
    void anUnknownStepPluginFailsStartupNamingTheStep() {
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("NoSuchPayload", null))), Map.of()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchPayload");
    }

    @Test
    void aRecordScopePluginIsRejectedAsAStep() {
        // InjectHeader is record-scope; it must not resolve as a payload-scope chain step
        Map<String, PayloadTransformService<?>> plugins = Map.of(); // record-scope plugins are absent from the payload registry
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("InjectHeader", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("InjectHeader");
    }

    @Test
    void aChildThatFailsToConfigureFailsStartupWithAttribution() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "AppendA", new Append("a"),
                "BoomAtConfig", new BoomAtConfig());
        assertThatThrownBy(() -> configureChain(
                List.of(new ChainConfig.Step("AppendA", null), new ChainConfig.Step("BoomAtConfig", null)), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("chain step 2 ('BoomAtConfig')")
                .hasMessageContaining("konfiguration");
    }

    @Test
    void aChildsOwnPluginConfigurationExceptionPassesThroughUnwrapped() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "BoomAtConfig", new BoomAtConfig(new PluginConfigurationException("bad config value")));
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("BoomAtConfig", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessage("bad config value");
    }

    @Test
    void aChainStepNamingAChainFailsStartupWithTheCycleGuard() {
        // The nested chain's own configuration is irrelevant: the guard fires before any child is resolved.
        ChainConfig nested = new ChainConfig(List.of(new ChainConfig.Step("Echo", null)));
        Map<String, PayloadTransformService<?>> plugins = Map.of("Chain", new Chain());
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("Chain", nested))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("cyclic");
    }

    @Test
    void aTransitiveCycleThroughACompositeFailsStartup() {
        // A composite that resolves a chain from within its own configure: the guard must catch it even
        // though the chain is never named from a chain step directly.
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Chain", new Chain(),
                "Composite", new CompositeResolvingChain());
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("Composite", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("cyclic");
    }

    @Test
    void anEmptyStepsListIsRejected() {
        assertThatThrownBy(() -> new ChainConfig(List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one step");
    }

    @Test
    void aNullStepsListIsRejected() {
        assertThatThrownBy(() -> new ChainConfig(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aStepWithNoPluginNameIsRejected() {
        assertThatThrownBy(() -> new ChainConfig.Step(null, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ChainConfig.Step("", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aChildReturningANullTransformFailsStartup() {
        Map<String, PayloadTransformService<?>> plugins = Map.of("NullTransform", new NullTransform());
        assertThatThrownBy(() -> configure(new ChainConfig(List.of(new ChainConfig.Step("NullTransform", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("chain step 1 ('NullTransform')")
                .hasMessageContaining("null transform");
    }

    // --- lifecycle ---

    @Test
    void closeClosesChildrenInReverseCreationOrder() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "AppendA", new Append("a"),
                "AppendB", new Append("b"));
        PayloadTransform transform = configure(new ChainConfig(List.of(
                new ChainConfig.Step("AppendA", null), new ChainConfig.Step("AppendB", null))), plugins);

        new Chain().close(transform);

        assertThat(closeJournal).containsExactly("append-b", "append-a");
    }

    @Test
    void closeStillClosesRemainingChildrenWhenOneFails() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "AppendA", new Append("a"),
                "ExplodingClose", new Append("close", new RuntimeException("close boom")));
        PayloadTransform transform = configure(new ChainConfig(List.of(
                new ChainConfig.Step("AppendA", null), new ChainConfig.Step("ExplodingClose", null))), plugins);

        // no exception escapes close; the remaining children are still closed
        new Chain().close(transform);
        assertThat(closeJournal).containsExactly("append-close", "append-a");
    }

    // --- the zero-marshalling property: tag-compatible links share the tree-carried payload ---

    @Test
    void aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks() {
        // Link 1 (JsonPropertyDeletion) parses the payload into a tree-carried payload; link 2 reads it with
        // a different JsonCodec instance — tag-compatible, so the carried tree is reused untouched.
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("JsonPropertyDeletion", new JsonPropertyDeletion());
        plugins.put("TreeProbe", new TreeProbe());
        PayloadTransform chain = configure(new ChainConfig(List.of(
                new ChainConfig.Step("JsonPropertyDeletion", new JsonPropertyDeletionConfig(List.of("$.card.cvv"))),
                new ChainConfig.Step("TreeProbe", null))), plugins);
        CountingContext context = new CountingContext();

        Payload out = payloadOf(chain.apply(payload("{\"card\":{\"cvv\":\"123\",\"pan\":\"4111\"}}"), context));

        // the input is Bytes: link 1 parses once, re-tags directly (no context.write); link 2 tag-reuses it.
        // A Tree input (the pipeline's real shape) makes link 1 zero-read — see JsonPropertyDeletionTest.
        assertThat(context.reads.get()).isEqualTo(2);
        assertThat(context.writes.get()).isZero();
        // link 2 observed the carried tree object itself, not a re-parse
        Payload finalPayload = out;
        assertThat(TreeProbe.capturedTree.get()).isNotNull();
        assertThat(finalPayload.as(new JsonCodec())).isSameAs(TreeProbe.capturedTree.get());
        // and the cvv is gone
        assertThat(stringOf(out)).doesNotContain("cvv").contains("pan");
    }

    @Test
    void anIncompatibleLinkFallsBackToReEncodeAndParse() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("JsonPropertyDeletion", new JsonPropertyDeletion());
        plugins.put("JsonPatchApplication", new JsonPatchApplication());
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ArrayNode patch = mapper.createArrayNode();
        com.fasterxml.jackson.databind.node.ObjectNode operation = patch.addObject();
        operation.put("op", "replace");
        operation.put("path", "/card/pan");
        operation.put("value", "****");
        PayloadTransform chain = configure(new ChainConfig(List.of(
                new ChainConfig.Step("JsonPropertyDeletion", new JsonPropertyDeletionConfig(List.of("$.card.cvv"))),
                new ChainConfig.Step("JsonPatchApplication", new JsonPatchApplicationConfig(patch)))), plugins);

        Payload out = payloadOf(chain.apply(payload("{\"card\":{\"cvv\":\"123\",\"pan\":\"4111\"}}"), PayloadContext.simple()));

        assertThat(stringOf(out)).doesNotContain("cvv").contains("****");
    }

    // --- presence transit through the chain ---

    @Test
    void anAbsentMemberPassesThroughTheChainReferenceIdentical() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("Echo", new Echo());
        plugins.put("Probe", new Probe(new java.util.concurrent.atomic.AtomicReference<>()));
        PayloadTransform chain = configureChain(
                List.of(new ChainConfig.Step("Echo", null), new ChainConfig.Step("Probe", null)), plugins);

        Result<Payload> result = chain.apply(Payload.Null.INSTANCE, PayloadContext.simple()).toCompletableFuture().join();

        assertThat(result).isInstanceOf(Result.Value.class);
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    // --- Clear short-circuits; Problems abort with attribution ---

    @Test
    void aClearFromAChildShortCircuitsTheRemainingSteps() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("AppendA", new Append("a"));
        plugins.put("Clearer", new ClearChild());
        plugins.put("AppendB", new Append("b"));
        PayloadTransform chain = configureChain(
                List.of(new ChainConfig.Step("AppendA", null), new ChainConfig.Step("Clearer", null), new ChainConfig.Step("AppendB", null)),
                plugins);

        Result<Payload> result = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture().join();

        assertThat(result).isInstanceOf(Result.Clear.class);
        assertThat(journal).containsExactly("append-a", "clear");
    }

    @Test
    void problemsFromAChildAbortTheSequenceAndNameTheChild() {
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("AppendA", new Append("a"));
        plugins.put("ProblemChild", new ProblemsChild("payload is not JSON"));
        plugins.put("AppendB", new Append("b"));
        PayloadTransform chain = configureChain(
                List.of(new ChainConfig.Step("AppendA", null), new ChainConfig.Step("ProblemChild", null), new ChainConfig.Step("AppendB", null)),
                plugins);

        assertFailsWith(chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture(),
                PermanentTransformException.class, "chain step 2 ('ProblemChild')", "payload is not JSON");
        assertThat(journal).containsExactly("append-a");
    }

    @Test
    void problemsFromAChildArePermanentNotTemporary() {
        Map<String, PayloadTransformService<?>> plugins = Map.of("ProblemChild", new ProblemsChild("nope"));
        PayloadTransform chain = configureChain(List.of(new ChainConfig.Step("ProblemChild", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertThatThrownBy(future::join).satisfies(e -> {
            Throwable found = findCause(e, TemporaryTransformException.class);
            assertThat(found).as("problems are never temporary").isNull();
            assertThat(findCause(e, PermanentTransformException.class)).isNotNull();
        });
    }

    // --- YAML binding: the same ConfigParser the deployed proxy uses ---

    private static ChainConfig bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, ChainConfig.class);
    }

    private static List<String> messagesOf(Throwable e) {
        List<String> messages = new ArrayList<>();
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null) {
                messages.add(t.getMessage());
            }
        }
        return messages;
    }

    @Test
    void yamlStepsBindAgainstEachPluginsOwnConfigType() throws IOException {
        ChainConfig config = bind("""
                steps:
                  - plugin: JsonPropertyDeletion
                    config:
                      remove: ["$.card.cvv"]
                  - plugin: JsonPatchApplication
                    config:
                      patch:
                        - { op: replace, path: /card/token, value: "***" }
                """);

        assertThat(config.steps()).hasSize(2);
        assertThat(config.steps().get(0).plugin()).isEqualTo("JsonPropertyDeletion");
        assertThat(config.steps().get(0).config()).isInstanceOf(JsonPropertyDeletionConfig.class);
        assertThat(config.steps().get(1).config()).isInstanceOf(JsonPatchApplicationConfig.class);
    }

    @Test
    void yamlStepWithoutConfigBindsNull() throws IOException {
        ChainConfig config = bind("""
                steps:
                  - plugin: JsonPropertyDeletion
                """);

        assertThat(config.steps()).hasSize(1);
        assertThat(config.steps().get(0).config()).isNull();
    }

    @Test
    void yamlUnknownPluginNameFailsBindingNamingIt() {
        assertThatThrownBy(() -> bind("""
                steps:
                  - plugin: NoSuchPayloadPlugin
                """))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(m -> m.contains("NoSuchPayloadPlugin")));
    }

    @Test
    void yamlRecordScopePluginIsRejectedAsAStep() {
        assertThatThrownBy(() -> bind("""
                steps:
                  - plugin: InjectHeader
                    config: { key: x, value: y }
                """))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(m -> m.contains("InjectHeader")));
    }

    @Test
    void yamlEmptyStepsListFailsBinding() {
        assertThatThrownBy(() -> bind("steps: []"))
                .satisfies(e -> assertThat(messagesOf(e)).anyMatch(m -> m.contains("at least one step")));
    }

    @Test
    void yamlMissingStepsKeyFailsBinding() {
        assertThatThrownBy(() -> bind("{}")).isInstanceOf(Exception.class);
    }

    @Test
    void yamlStepConfigOfTheWrongShapeFailsBinding() {
        // the nested config must bind against the nested plugin's config type; a scalar cannot bind to a record
        assertThatThrownBy(() -> bind("""
                steps:
                  - plugin: JsonPropertyDeletion
                    config: "bogus"
                """))
                .isInstanceOf(Exception.class);
    }

    // --- test plugins ---

    /** Appends a configured suffix to the payload bytes; journals its invocation. */
    private static final class Append implements PayloadTransformService<Append.Config> {
        private final String id;
        private final RuntimeException closeFailure;

        private Append(String id) {
            this(id, null);
        }

        private Append(String id, RuntimeException closeFailure) {
            this.id = id;
            this.closeFailure = closeFailure;
        }

        @Override
        public PayloadTransform configure(Config config, PayloadInitializationContext context) {
            return (member, context1) -> {
                journal.add("append-" + id);
                ByteBuffer bytes = member.bytes();
                byte[] in = new byte[bytes.remaining()];
                bytes.get(in);
                byte[] out = java.util.Arrays.copyOf(in, in.length + id.length());
                byte[] suffix = id.getBytes(StandardCharsets.UTF_8);
                System.arraycopy(suffix, 0, out, in.length, suffix.length);
                return CompletableFuture.completedFuture(Result.value(Payload.ofBytes(ByteBuffer.wrap(out))));
            };
        }

        @Override
        public void close(PayloadTransform created) {
            closeJournal.add("append-" + id);
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        record Config() {}
    }

    /** A link that returns its argument, reference-identical. */
    private static final class Echo implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            journal.add("echo");
            return (member, context1) -> CompletableFuture.completedFuture(Result.value(member));
        }
    }

    /** Captures the context handed to the link; returns the member unchanged. */
    private static final class Probe implements PayloadTransformService<Object> {
        private final AtomicReference<PayloadContext> seen;

        private Probe(AtomicReference<PayloadContext> seen) {
            this.seen = seen;
        }

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> {
                seen.set(context1);
                return CompletableFuture.completedFuture(Result.value(member));
            };
        }
    }

    /** Throws the configured exception, synchronously or from a failed future. */
    private static final class Exploding implements PayloadTransformService<Object> {
        private final RuntimeException toThrow;
        private final boolean async;

        private Exploding(RuntimeException toThrow, boolean async) {
            this.toThrow = toThrow;
            this.async = async;
        }

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            if (async) {
                return (member, context1) -> {
                    journal.add("explode");
                    return CompletableFuture.failedFuture(toThrow);
                };
            }
            return (member, context1) -> {
                journal.add("explode");
                throw toThrow;
            };
        }
    }

    /** Returns a Java-null stage. */
    private static final class NullStage implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> null;
        }
    }

    /** Completes its future with a null result. */
    private static final class NullResult implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> CompletableFuture.completedFuture((Result<Payload>) null);
        }
    }

    /** Throws in configure; with a configured exception, throws that instead. */
    private static final class BoomAtConfig implements PayloadTransformService<Object> {
        private final RuntimeException toThrow;

        private BoomAtConfig() {
            this(new IllegalStateException("konfiguration"));
        }

        private BoomAtConfig(RuntimeException toThrow) {
            this.toThrow = toThrow;
        }

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            throw toThrow;
        }
    }

    /** A transform factory that returns a Java-null transform. */
    private static final class NullTransform implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return null;
        }
    }

    /** Completes with {@link Result#clear()}; journals "clear" at invocation time. */
    private static final class ClearChild implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> {
                journal.add("clear");
                return CompletableFuture.completedFuture(Result.clear());
            };
        }
    }

    /** Completes with {@code Result.problems(...)} carrying one problem with the given message. */
    private static final class ProblemsChild implements PayloadTransformService<Object> {
        private final String message;

        private ProblemsChild(String message) {
            this.message = message;
        }

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> CompletableFuture.completedFuture(
                    Result.problems(List.of(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem("parse", "/", message))));
        }
    }

    /** A composite that resolves a chain from within its own configure — the cycle the guard exists for. */
    private static final class CompositeResolvingChain implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            PayloadTransformService<Object> chain = (PayloadTransformService<Object>) context.pluginInstance(PayloadTransformService.class, "Chain");
            return chain.configure(new ChainConfig(List.of(new ChainConfig.Step("Echo", null))), context);
        }
    }

    /** Reads the payload as JSON with a fresh codec instance and captures the tree object. */
    private static final class TreeProbe implements PayloadTransformService<Object> {
        static final AtomicReference<JsonNode> capturedTree = new AtomicReference<>();

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            JsonCodec codec = new JsonCodec();
            return (member, context1) -> {
                capturedTree.set(context1.read(member, codec));
                return CompletableFuture.completedFuture(Result.value(member));
            };
        }
    }

    /** A context that counts read/write calls, delegating to the stateless pass-through of simple(). */
    private static final class CountingContext implements PayloadContext {
        private final PayloadContext delegate = PayloadContext.simple();
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger writes = new AtomicInteger();

        @Override
        public <T> T read(Payload payload, PayloadCodec<T> codec) {
            reads.incrementAndGet();
            return delegate.read(payload, codec);
        }

        @Override
        public <T> Payload write(PayloadCodec<T> codec, T tree) {
            writes.incrementAndGet();
            return delegate.write(codec, tree);
        }
    }
}
