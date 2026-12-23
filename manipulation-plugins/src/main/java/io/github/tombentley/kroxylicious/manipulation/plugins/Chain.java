/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * A composite payload-scope step: applies a configured, ordered sequence of payload-scope plugins to one
 * payload, one member at a time. The typical use is to compose several payload-scope plugins — redaction,
 * then patching, say — on a single record member inside one {@code ApplyTo} step:
 *
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: JsonRemoveProperties
 *             config: { remove: ["$.card.cvv"] }
 *           - plugin: JsonApplyPatch
 *             config:
 *               patch: [ { op: replace, path: /card/token, value: "***" } ]
 * }</pre>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>The steps run strictly in configured order, sequentially with respect to one member; to the steps
 *       before and after the chain, the chain is one payload step. Steps for different members or records may
 *       run concurrently, as with any payload-scope step.</li>
 *   <li>The payload threads through the sequence: a step's output is the next step's input, carried as-is.
 *       A step that returns its argument unchanged keeps the whole sequence zero-copy — if no step writes, the
 *       chain returns the original payload reference-identical. Reuse between links still requires compatible
 *       {@code CodecTag}s (same codec class, same schema key): a link reading with an incompatible codec
 *       re-encodes+parses — correct, just slower. Links that write trees (the format modules' codecs)
 *       give the chain its single-decode property for the whole pipeline.</li>
 *   <li>Each step completes with a {@link Result}. A {@code Value}'s payload is carried to the next step. A
 *       {@code Clear} from a step short-circuits the remaining steps and is returned as the chain's outcome —
 *       it is not an error, so it is not attributed to the step and fails nothing; the enclosing bridge maps it
 *       kind-aware (tombstoning or removing the member). A {@code Problems} from a step aborts the sequence —
 *       later steps are not invoked — and fails the member, attributed to that step: the chain wraps the problems
 *       in a permanent exception naming the 1-based step index and the step's plugin, and the enclosing bridge
 *       adds the member context.</li>
 *   <li>Operations recorded against the record context by one link — header operations in particular
 *       ({@code PayloadContext.appendHeader} / {@code removeLastHeader}) — accumulate across the links in call
 *       order; they are visible to later links and fold onto (or are discarded with) the member edit at the
 *       enclosing bridge, exactly as the member's bytes do.</li>
 *   <li><b>First failure aborts.</b> If a step fails — or returns a null stage, completes with a null result,
 *       throws, or completes with {@link Result.Problems} — the chain stops and the member fails; later steps are
 *       not invoked. Per the payload-scope contract, a step signals permanent vs temporary by throwing (or
 *       completing with) a
 *       {@link PermanentTransformException} / {@link TemporaryTransformException} (or subclass); the chain
 *       preserves the case, wrapping for attribution — the message names the 1-based step index and the
 *       step's plugin, the original is the cause. Any other exception is permanent. The member context (which
 *       record member) is added by the enclosing {@code ApplyTo} wrapper, not by the chain.</li>
 *   <li>Steps are resolved and configured at startup, in configured order; a step that is not a known
 *       payload-scope step, or that fails to configure, fails startup with a message naming the step's index
 *       and plugin.</li>
 *   <li><b>A chain cannot nest inside a chain</b> — directly or transitively — and neither can any other
 *       composite that reaches this class: configuring a chain from within a chain's startup fails with
 *       {@link PluginConfigurationException}. This bounds startup resolution for cyclic step references.
 *       (Without the guard, {@code plugin: Chain} as a step would recurse until stack overflow at proxy
 *       startup.)</li>
 * </ul>
 */
@Plugin(configType = Chain.Config.class)
public final class Chain implements PayloadTransformService<Chain.Config> {

    // Depth of nested chain configuration on this thread. A chain configured from within a chain's configure
    // is a cyclic composition (a chain naming itself, or a mutual cycle through third-party composites that
    // eventually resolve a chain) and fails fast at startup. Since any chain nested in a chain is refused
    // outright, the depth here never exceeds 1 — which is what makes the fail-fast reachable and bounds
    // startup resolution without a separate counter. Children of OTHER plugins cannot be observed here.
    private static final ThreadLocal<Integer> CONFIGURE_DEPTH = ThreadLocal.withInitial(() -> 0);

    private static final org.slf4j.Logger LOGGER = getLogger(Chain.class);

    /**
     * Configuration for the plugin.
     * @param steps the payload-scope steps to apply, in order (at least one; required)
     */
    public record Config(@JsonProperty(required = true) List<Step> steps) {

        /**
         * Applies the defaults and validates the members.
         */
        public Config {
            Objects.requireNonNull(steps, "steps must not be null; configure at least one step");
            steps = List.copyOf(steps);
            if (steps.isEmpty()) {
                throw new IllegalArgumentException("steps must contain at least one step");
            }
        }
    }

    /**
     * One configured step of the chain. The nested payload-scope step is resolved and configured at startup,
     * once, before the proxy starts serving; its configuration is understood only by that plugin.
     * @param plugin the payload-scope plugin implementation name (required, never empty)
     * @param config the payload-scope plugin's own configuration; bound at configuration-parse time against
     *               that plugin's config type. May be absent: absent means the plugin is configured with a
     *               null configuration, which a plugin that takes no configuration accepts
     */
    public record Step(@JsonProperty(required = true) @PluginImplName(PayloadTransformService.class) String plugin,
                       @PluginImplConfig(implNameProperty = "plugin") @Nullable Object config) {

        /**
         * Applies defaults and validates the members.
         */
        public Step {
            Objects.requireNonNull(plugin, "steps[].plugin must not be null");
            if (plugin.isEmpty()) {
                throw new IllegalArgumentException("steps[].plugin must not be empty");
            }
        }
    }

    /**
     * Creates the plugin.
     */
    public Chain() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        if (config == null) {
            throw new PluginConfigurationException(
                    "configuration must not be null; expected a 'steps' list, e.g. config: { steps: [...] }");
        }
        Objects.requireNonNull(context, "context must not be null");
        int depth = CONFIGURE_DEPTH.get();
        if (depth > 0) {
            throw new PluginConfigurationException(
                    "a chain may not be configured from within a chain (cyclic composition); flatten the nesting into one chain's steps");
        }
        CONFIGURE_DEPTH.set(depth + 1);
        final List<Child> children;
        try {
            children = resolveChildren(config.steps(), context);
        }
        finally {
            CONFIGURE_DEPTH.set(depth);
        }
        return new ChainTransform(children);
    }

    @Override
    public void close(PayloadTransform created) {
        if (created instanceof ChainTransform chain) {
            // children close in reverse creation (startup) order, mirroring shutdown conventions; a failing
            // child does not stop the rest from closing, and nothing is thrown — close has no error channel,
            // and a partially-closed shutdown must not mask a clean stop of the remaining children
            for (int i = chain.children.size() - 1; i >= 0; i--) {
                Child child = chain.children.get(i);
                try {
                    child.service.close(child.transform);
                }
                catch (RuntimeException e) {
                    LOGGER.warn("chain step {} ('{}') failed to close", child.index, child.plugin, e);
                }
            }
        }
    }

    private static List<Child> resolveChildren(List<Step> steps, PayloadInitializationContext context) {
        List<Child> children = new ArrayList<>(steps.size());
        for (int i = 0; i < steps.size(); i++) {
            Step step = steps.get(i);
            int index = i + 1; // 1-based: matches how Proxy Users count steps in a YAML list
            PayloadTransformService<Object> service = resolveChild(step.plugin(), context, index);
            PayloadTransform transform = configureChild(step, service, context, index);
            children.add(new Child(index, step.plugin(), service, transform));
        }
        return List.copyOf(children);
    }

    @SuppressWarnings("unchecked")
    private static PayloadTransformService<Object> resolveChild(String plugin, PayloadInitializationContext context,
                                                                int index) {
        final PayloadTransformService<Object> service;
        try {
            service = (PayloadTransformService<Object>) context.pluginInstance(PayloadTransformService.class, plugin);
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "chain step " + index + " names plugin '" + plugin + "', which is not a known "
                            + "payload-scope step (PayloadTransformService); only payload-scope plugins may be nested in a chain",
                    e);
        }
        if (service == null) {
            throw new PluginConfigurationException(
                    "chain step " + index + " ('" + plugin + "') resolved to null; only payload-scope plugins may be nested in a chain");
        }
        return service;
    }

    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null transforms at runtime; fail with a legible message
    private static PayloadTransform configureChild(Step step, PayloadTransformService<Object> service,
                                                   PayloadInitializationContext context, int index) {
        final PayloadTransform transform;
        try {
            transform = service.configure(step.config(), context);
        }
        catch (RuntimeException e) {
            if (e instanceof PluginConfigurationException pluginConfiguration) {
                throw pluginConfiguration;
            }
            throw new PluginConfigurationException(
                    "chain step " + index + " ('" + step.plugin() + "') failed to configure: " + e, e);
        }
        if (transform == null) {
            throw new PluginConfigurationException(
                    "chain step " + index + " ('" + step.plugin() + "') returned a null transform");
        }
        return transform;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static PermanentTransformException problemFailure(Child child, Result.Problems<Payload> problems) {
        // Problems are data, not an exception: build the same attribution shape childFailure produces, naming
        // the 1-based step index and plugin, with the problems as the message body. Always permanent.
        String joined = problems.problems().stream().map(ValidationProblem::toString)
                .collect(java.util.stream.Collectors.joining("; "));
        return new PermanentTransformException("chain step " + child.index + " ('" + child.plugin + "') failed: " + joined);
    }

    private static TransformException childFailure(Child child, Throwable cause) {
        // Same categorisation rule as ApplyTo's nested payload step: a step signals permanent vs temporary by
        // throwing (or completing with) a Permanent/TemporaryTransformException (or subclass); the case is
        // preserved, wrapped for attribution — the message names the step's 1-based index and plugin, the
        // original is the cause. Any other exception type is permanent.
        String message = "chain step " + child.index + " ('" + child.plugin + "') failed: " + cause;
        if (cause instanceof TemporaryTransformException) {
            return new TemporaryTransformException(message, cause);
        }
        return new PermanentTransformException(message, cause);
    }

    /**
     * One configured step of a chain: the service instance (for its lifecycle) and the configured transform.
     */
    private record Child(int index, String plugin, PayloadTransformService<Object> service, PayloadTransform transform) {}

    private static final class ChainTransform implements PayloadTransform {

        private final List<Child> children;

        private ChainTransform(List<Child> children) {
            this.children = children;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            // Thread the outcome through the children sequentially. A child returning its argument unchanged
            // passes it on untouched; if no child writes, the chain returns the original payload object,
            // reference-identical. A Clear from a child short-circuits the rest — not an error, no attribution.
            CompletableFuture<Result<Payload>> current = CompletableFuture.completedFuture(Result.value(member));
            for (Child child : children) {
                current = current.thenCompose(result -> switch (result) {
                    case Result.Value<Payload> value -> callChild(child, value.root(), context);
                    case Result.Clear<Payload> clear -> CompletableFuture.completedFuture(clear);
                    case Result.Problems<Payload> problems -> CompletableFuture.completedFuture(problems);
                });
            }
            return current;
        }

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; fail with a legible message
        private static CompletionStage<Result<Payload>> callChild(Child child, Payload payload, PayloadContext context) {
            final CompletionStage<Result<Payload>> stage;
            try {
                stage = child.transform.apply(payload, context);
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(childFailure(child, e));
            }
            if (stage == null) {
                return CompletableFuture.failedFuture(childFailure(child,
                        new IllegalStateException("payload-scope plugin '" + child.plugin + "' returned a null stage")));
            }
            return stage.handle((out, error) -> {
                if (error != null) {
                    throw childFailure(child, unwrap(error));
                }
                if (out == null) {
                    throw childFailure(child,
                            new IllegalStateException("payload-scope plugin '" + child.plugin + "' completed with a null result"));
                }
                if (out instanceof Result.Problems<Payload> problems) {
                    throw problemFailure(child, problems);
                }
                return out;
            });
        }
    }
}
