/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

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

import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.applypatch.JsonApplyPatch;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.removeproperties.JsonRemoveProperties;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;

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

    private static PayloadTransform configure(Chain.Config config, Map<String, PayloadTransformService<?>> plugins) {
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

    private static PayloadTransform configureChain(List<Chain.Step> steps, Map<String, PayloadTransformService<?>> plugins) {
        return configure(new Chain.Config(steps), plugins);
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
                List.of(new Chain.Step("AppendA", null), new Chain.Step("AppendB", null)), standardLinks());

        Payload out = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture().join();

        assertThat(journal).containsExactly("append-a", "append-b");
        assertThat(stringOf(out)).isEqualTo("xab");
    }

    @Test
    void aPayloadNoChildChangesIsReturnedReferenceIdentical() {
        Map<String, PayloadTransformService<?>> plugins = Map.of("Echo", new Echo());
        PayloadTransform chain = configure(new Chain.Config(List.of(new Chain.Step("Echo", null),
                new Chain.Step("Echo", null))), plugins);
        Payload in = payload("x");

        Payload out = chain.apply(in, PayloadContext.simple()).toCompletableFuture().join();

        assertThat(out).isSameAs(in);
    }

    @Test
    void childrenSeeTheSameContext() {
        AtomicReference<PayloadContext> seen = new AtomicReference<>();
        Map<String, PayloadTransformService<?>> plugins = Map.of("Probe", new Probe(seen));
        PayloadTransform chain = configure(new Chain.Config(List.of(new Chain.Step("Probe", null))), plugins);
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
                List.of(new Chain.Step("AppendA", null), new Chain.Step("Exploding", null), new Chain.Step("AppendB", null)),
                plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, TemporaryTransformException.class, "chain step 2 ('Exploding')", "registry down");
        assertThat(journal).containsExactly("append-a", "explode");
    }

    @Test
    void aPermanentFailureKeepsItsCase() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new PermanentTransformException("bad payload"), false));
        PayloadTransform chain = configureChain(List.of(new Chain.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('Exploding')");
    }

    @Test
    void anUnknownRuntimeExceptionBecomesPermanent() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new IllegalStateException("boom"), false));
        PayloadTransform chain = configureChain(List.of(new Chain.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('Exploding')", "boom");
    }

    @Test
    void anAsyncFailureIsCasePreservedAndAttributed() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "Exploding", new Exploding(new TemporaryTransformException("timeout"), true));
        PayloadTransform chain = configureChain(List.of(new Chain.Step("Exploding", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, TemporaryTransformException.class, "chain step 1 ('Exploding')");
    }

    @Test
    void aChildReturningANullStageFailsTheMemberPermanently() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "NullStage", new NullStage());
        PayloadTransform chain = configureChain(List.of(new Chain.Step("NullStage", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('NullStage')", "null stage");
    }

    @Test
    void aChildCompletingWithANullPayloadFailsTheMemberPermanently() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "NullPayload", new NullPayload());
        PayloadTransform chain = configureChain(List.of(new Chain.Step("NullPayload", null)), plugins);

        var future = chain.apply(payload("x"), PayloadContext.simple()).toCompletableFuture();

        assertFailsWith(future, PermanentTransformException.class, "chain step 1 ('NullPayload')", "null payload");
    }

    // --- startup: resolution, configuration, the cycle guard ---

    @Test
    void anUnknownStepPluginFailsStartupNamingTheStep() {
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("NoSuchPayload", null))), Map.of()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchPayload");
    }

    @Test
    void aRecordScopePluginIsRejectedAsAStep() {
        // InjectHeader is record-scope; it must not resolve as a payload-scope chain step
        Map<String, PayloadTransformService<?>> plugins = Map.of(); // record-scope plugins are absent from the payload registry
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("InjectHeader", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("InjectHeader");
    }

    @Test
    void aChildThatFailsToConfigureFailsStartupWithAttribution() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "AppendA", new Append("a"),
                "BoomAtConfig", new BoomAtConfig());
        assertThatThrownBy(() -> configureChain(
                List.of(new Chain.Step("AppendA", null), new Chain.Step("BoomAtConfig", null)), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("chain step 2 ('BoomAtConfig')")
                .hasMessageContaining("konfiguration");
    }

    @Test
    void aChildsOwnPluginConfigurationExceptionPassesThroughUnwrapped() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "BoomAtConfig", new BoomAtConfig(new PluginConfigurationException("bad config value")));
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("BoomAtConfig", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessage("bad config value");
    }

    @Test
    void aChainStepNamingAChainFailsStartupWithTheCycleGuard() {
        // The nested chain's own configuration is irrelevant: the guard fires before any child is resolved.
        Chain.Config nested = new Chain.Config(List.of(new Chain.Step("Echo", null)));
        Map<String, PayloadTransformService<?>> plugins = Map.of("Chain", new Chain());
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("Chain", nested))), plugins))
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
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("Composite", null))), plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("cyclic");
    }

    @Test
    void anEmptyStepsListIsRejected() {
        assertThatThrownBy(() -> new Chain.Config(List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one step");
    }

    @Test
    void aNullStepsListIsRejected() {
        assertThatThrownBy(() -> new Chain.Config(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aStepWithNoPluginNameIsRejected() {
        assertThatThrownBy(() -> new Chain.Step(null, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Chain.Step("", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aChildReturningANullTransformFailsStartup() {
        Map<String, PayloadTransformService<?>> plugins = Map.of("NullTransform", new NullTransform());
        assertThatThrownBy(() -> configure(new Chain.Config(List.of(new Chain.Step("NullTransform", null))), plugins))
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
        PayloadTransform transform = configure(new Chain.Config(List.of(
                new Chain.Step("AppendA", null), new Chain.Step("AppendB", null))), plugins);

        new Chain().close(transform);

        assertThat(closeJournal).containsExactly("append-b", "append-a");
    }

    @Test
    void closeStillClosesRemainingChildrenWhenOneFails() {
        Map<String, PayloadTransformService<?>> plugins = Map.of(
                "AppendA", new Append("a"),
                "ExplodingClose", new Append("close", new RuntimeException("close boom")));
        PayloadTransform transform = configure(new Chain.Config(List.of(
                new Chain.Step("AppendA", null), new Chain.Step("ExplodingClose", null))), plugins);

        // no exception escapes close; the remaining children are still closed
        new Chain().close(transform);
        assertThat(closeJournal).containsExactly("append-close", "append-a");
    }

    // --- the zero-marshalling property: tag-compatible links share the tree-carried payload ---

    @Test
    void aTreeCarriedPayloadThreadsAcrossTagCompatibleLinks() {
        // Link 1 (JsonRemoveProperties) parses the payload into a tree-carried payload; link 2 reads it with
        // a different JsonCodec instance — tag-compatible, so the carried tree is reused untouched.
        Map<String, PayloadTransformService<?>> plugins = new java.util.HashMap<>();
        plugins.put("JsonRemoveProperties", new JsonRemoveProperties());
        plugins.put("TreeProbe", new TreeProbe());
        PayloadTransform chain = configure(new Chain.Config(List.of(
                new Chain.Step("JsonRemoveProperties", new JsonRemoveProperties.Config(List.of("$.card.cvv"))),
                new Chain.Step("TreeProbe", null))), plugins);
        CountingContext context = new CountingContext();

        Payload out = chain.apply(payload("{\"card\":{\"cvv\":\"123\",\"pan\":\"4111\"}}"), context)
                .toCompletableFuture().join();

        // link 1 read once and wrote once (tree-carried); link 2 read once; nobody re-encoded
        assertThat(context.reads.get()).isEqualTo(2);
        assertThat(context.writes.get()).isEqualTo(1);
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
        plugins.put("JsonRemoveProperties", new JsonRemoveProperties());
        plugins.put("JsonApplyPatch", new JsonApplyPatch());
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ArrayNode patch = mapper.createArrayNode();
        com.fasterxml.jackson.databind.node.ObjectNode operation = patch.addObject();
        operation.put("op", "replace");
        operation.put("path", "/card/pan");
        operation.put("value", "****");
        PayloadTransform chain = configure(new Chain.Config(List.of(
                new Chain.Step("JsonRemoveProperties", new JsonRemoveProperties.Config(List.of("$.card.cvv"))),
                new Chain.Step("JsonApplyPatch", new JsonApplyPatch.Config(patch)))), plugins);

        Payload out = chain.apply(payload("{\"card\":{\"cvv\":\"123\",\"pan\":\"4111\"}}"), PayloadContext.simple())
                .toCompletableFuture().join();

        assertThat(stringOf(out)).doesNotContain("cvv").contains("****");
    }

    // --- YAML binding: the same ConfigParser the deployed proxy uses ---

    private static Chain.Config bind(String yaml) throws IOException {
        return ConfigParser.createObjectMapper().readValue(yaml, Chain.Config.class);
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
        Chain.Config config = bind("""
                steps:
                  - plugin: JsonRemoveProperties
                    config:
                      remove: ["$.card.cvv"]
                  - plugin: JsonApplyPatch
                    config:
                      patch:
                        - { op: replace, path: /card/token, value: "***" }
                """);

        assertThat(config.steps()).hasSize(2);
        assertThat(config.steps().get(0).plugin()).isEqualTo("JsonRemoveProperties");
        assertThat(config.steps().get(0).config()).isInstanceOf(JsonRemoveProperties.Config.class);
        assertThat(config.steps().get(1).config()).isInstanceOf(JsonApplyPatch.Config.class);
    }

    @Test
    void yamlStepWithoutConfigBindsNull() throws IOException {
        Chain.Config config = bind("""
                steps:
                  - plugin: JsonRemoveProperties
                """);

        assertThat(config.steps()).hasSize(1);
        assertThat(config.steps().get(0).config()).isNull();
    }

    @Test
    void yamlUnknownPluginNameFailsBindingNamingIt() {
        assertThatThrownBy(() -> bind("""
                steps:
                  - plugin: NoSuchPayloadPlugin
                    config: {}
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
                  - plugin: JsonRemoveProperties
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
                return CompletableFuture.completedFuture(Payload.ofBytes(ByteBuffer.wrap(out)));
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
            return (member, context1) -> CompletableFuture.completedFuture(member);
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
                return CompletableFuture.completedFuture(member);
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

    /** Completes its future with a null payload. */
    private static final class NullPayload implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            return (member, context1) -> CompletableFuture.completedFuture(null);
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

    /** A composite that resolves a chain from within its own configure — the cycle the guard exists for. */
    private static final class CompositeResolvingChain implements PayloadTransformService<Object> {

        @Override
        public PayloadTransform configure(Object config, PayloadInitializationContext context) {
            PayloadTransformService<Object> chain = (PayloadTransformService<Object>) context.pluginInstance(PayloadTransformService.class, "Chain");
            return chain.configure(new Chain.Config(List.of(new Chain.Step("Echo", null))), context);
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
                return CompletableFuture.completedFuture(member);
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
