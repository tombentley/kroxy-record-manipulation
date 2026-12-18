/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.filter.ApplyToConfig.Absent;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderEdits;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

/**
 * The bridge between the record scope and the payload scope: applies a nested payload-scope step to one record
 * member — the key, the value, or every header with an exact, configured name — inside an otherwise record-scope
 * pipeline.
 *
 * <ul>
 *   <li><b>Target.</b> {@code recordMember: recordKey | recordValue | headersWithKey(<name>)}. The header
 *       form matches the exact name, never a pattern; every occurrence (including duplicates) is
 *       transformed.</li>
 *   <li><b>Absence.</b> A member that is not there is handled here, never by the payload-scope step:
 *       {@code onAbsentMember: skip} (the default) keeps the record unchanged, {@code onAbsentMember: fail}
 *       fails the record with the failure attributed to this step, {@code onAbsentMember: clear} ensures an
 *       already-absent member stays absent —
 *       an absent key or value is left alone, and for {@code headersWithKey(<name>)} every header with the name (including
 *       any with null values) is removed. A header with a null value carries no bytes, so it is treated as absent
 *       by this step.</li>
 *   <li><b>Nesting.</b> {@code via} names exactly one payload-scope step — {@code Chain} to compose an
 *       ordered sequence of several; resolved and configured at startup; anything that is not a
 *       payload-scope step is rejected at startup. While a failure is standing this step's {@code transform}
 *       is not invoked at all — {@code recover} is, and its default leaves the failure standing, so this step
 *       does not absorb failures. A nested step that fails signals permanent vs
 *       temporary by throwing {@link PermanentTransformException} / {@link TemporaryTransformException} (or any
 *       subclass): the categorisation is preserved, wrapped for attribution (plugin and member named, the
 *       original as cause). Any other exception type is permanent. A nested step that completes with
 *       {@link Result.Problems} fails the member permanently, attributed the same way (plugin and member named,
 *       the problems as the message). A nested step may also complete with {@link Result.Clear} — "ensure the
 *       targeted member is absent" — which is not an error: this step maps it kind-aware
 *       ({@code clearKey()} / {@code clearValue()} / {@code HeaderEdits.removeAll(name)}).</li>
 *   <li><b>Record context.</b> The nested step sees the topic, partition index and client subject of the record
 *       it is working on, and the headers as accumulated as of this step — never the raw wire headers. They are
 *       built fresh for each invocation ({@code PayloadContext.topic()/partition()/subject()/headers()}).</li>
 *   <li><b>Identity.</b> A payload-scope step that returns its argument unchanged leaves the record untouched;
 *       if nothing changes, this step emits an edit equivalent to {@code RecordEdit.keep()}.</li>
 * </ul>
 */
@Plugin(configType = ApplyToConfig.class)
public final class ApplyTo implements RecordTransformService<ApplyToConfig> {

    /**
     * Creates the plugin.
     */
    public ApplyTo() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(ApplyToConfig config, RecordInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        PayloadInitializationContext payloadContext = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                return context.pluginInstance(pluginClass, implementationName);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                return context.serviceClient(serviceClass, instanceName);
            }
        };
        PayloadTransformService<Object> viaService = resolveVia(config.via(), context);
        PayloadTransform viaTransform = configureVia(config.via(), viaService, payloadContext);
        return new ApplyToTransform(config.recordMember(), config.onAbsentMember(), config.via().plugin(), viaService, viaTransform);
    }

    @Override
    public void close(RecordTransform created) {
        if (created instanceof ApplyToTransform applyTo) {
            applyTo.close();
        }
    }

    @SuppressWarnings("unchecked")
    private static PayloadTransformService<Object> resolveVia(ApplyToConfig.Via via, RecordInitializationContext context) {
        final PayloadTransformService<Object> viaService;
        try {
            viaService = (PayloadTransformService<Object>) context.pluginInstance(PayloadTransformService.class, via.plugin());
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "ApplyTo.via names plugin '" + via.plugin() + "', which is not a known payload-scope step "
                            + "(PayloadTransformService); only payload-scope plugins may be nested in via",
                    e);
        }
        if (viaService == null) {
            throw new PluginConfigurationException(
                    "ApplyTo.via names plugin '" + via.plugin() + "', which resolved to null; only payload-scope plugins may be nested in via");
        }
        return viaService;
    }

    @SuppressWarnings("unchecked")
    private static PayloadTransform configureVia(ApplyToConfig.Via via,
                                                 PayloadTransformService<Object> viaService,
                                                 PayloadInitializationContext payloadContext) {
        final PayloadTransform viaTransform;
        try {
            viaTransform = viaService.configure(via.config(), payloadContext);
        }
        catch (RuntimeException e) {
            if (e instanceof PluginConfigurationException) {
                throw (PluginConfigurationException) e;
            }
            throw new PluginConfigurationException(
                    "payload-scope plugin '" + via.plugin() + "' failed to configure: " + e, e);
        }
        if (viaTransform == null) {
            throw new PluginConfigurationException(
                    "payload-scope plugin '" + via.plugin() + "' returned a null transform");
        }
        return viaTransform;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static byte[] toByteArray(ByteBuffer buffer) {
        byte[] out = new byte[buffer.remaining()];
        buffer.duplicate().get(out);
        return out;
    }

    /**
     * Which record member a {@code CLEAR} absence policy targets. Key and value are no-ops (the member is
     * already absent); headers are removed by name.
     */
    private enum MemberKind {
        KEY,
        VALUE,
        HEADER
    }

    private static final class ApplyToTransform implements RecordTransform {

        private final RecordMemberTarget target;
        private final Absent onAbsentMember;
        private final String viaPlugin;
        private final PayloadTransformService<Object> viaService;
        private final PayloadTransform via;

        private ApplyToTransform(RecordMemberTarget target, Absent onAbsentMember, String viaPlugin,
                                 PayloadTransformService<Object> viaService, PayloadTransform via) {
            this.target = target;
            this.onAbsentMember = onAbsentMember;
            this.viaPlugin = viaPlugin;
            this.viaService = viaService;
            this.via = via;
        }

        @Override
        public CompletionStage<StepOutcome> transform(StepInput input) {
            // while a failure is standing this step is not invoked (recover is, instead); and a drop edit
            // ends the pipeline before any later step runs
            ResolvedRecord resolved = input.resolved();
            PayloadContext payloadContext = recordContext(input, resolved);
            return switch (target.kind()) {
                case KEY -> applyScalar(resolved, true, payloadContext);
                case VALUE -> applyScalar(resolved, false, payloadContext);
                case HEADERS_WITH_KEY -> applyHeader(resolved, payloadContext);
            };
        }

        /**
         * Builds the per-invocation context for the nested payload-scope step: the topic, partition index and
         * client subject of the record being processed, plus the headers as accumulated as of this step (the resolved
         * view this bridge already resolved — never the raw wire headers). The underlying read/write behaviour
         * is the stateless pass-through of {@link PayloadContext#simple()}.
         */
        private static PayloadContext recordContext(StepInput input, ResolvedRecord resolved) {
            return new RecordContext(input.topic(), input.partition(), input.subject(), resolved.headers());
        }

        private void close() {
            viaService.close(via);
        }

        private CompletionStage<StepOutcome> applyScalar(ResolvedRecord resolved, boolean key, PayloadContext payloadContext) {
            ByteBuffer member = key ? resolved.key() : resolved.value();
            MemberKind kind = key ? MemberKind.KEY : MemberKind.VALUE;
            String what = key ? "key" : "value";
            if (member == null) {
                return onAbsentMemberOutcome(what, kind);
            }
            Payload in = Payload.ofBytes(member);
            return viaCall(in, what, payloadContext).thenApply(result -> {
                switch (result) {
                    case Result.Clear<Payload> clear -> {
                        // "ensure the targeted member is absent": tombstone the member; not an error
                        return clearEdit(key);
                    }
                    case Result.Value<Payload> value -> {
                        Payload out = value.root();
                        if (out == in) {
                            return new StepEdit(RecordEdit.keep());
                        }
                        if (out instanceof Payload.Null) {
                            // the stage voted the member ends absent
                            return clearEdit(key);
                        }
                        ByteBuffer bytes = ByteBuffer.wrap(toByteArray(out.bytes()));
                        RecordEdit edit = key
                                ? RecordEdit.builder().key(bytes).build()
                                : RecordEdit.builder().value(bytes).build();
                        return new StepEdit(edit);
                    }
                    case Result.Problems<Payload> problems -> throw problemsFailure(problems, what); // unreachable: viaCall maps Problems to a permanent failure
                }
            });
        }

        private CompletionStage<StepOutcome> applyHeader(ResolvedRecord resolved, PayloadContext payloadContext) {
            String name = Objects.requireNonNull(target.headerName());
            List<HeaderView> headers = resolved.headers();
            List<Integer> targets = new ArrayList<>();
            boolean nullValued = false;
            for (int i = 0; i < headers.size(); i++) {
                HeaderView header = headers.get(i);
                if (!header.name().equals(name)) {
                    continue;
                }
                if (header.value() == null) {
                    nullValued = true;
                }
                else {
                    targets.add(i);
                }
            }
            String what = "header '" + name + "'";
            if (targets.isEmpty()) {
                if (nullValued && onAbsentMember == Absent.CLEAR) {
                    return CompletableFuture.completedFuture(removeHeadersEdit(name));
                }
                if (nullValued && onAbsentMember == Absent.FAIL) {
                    return CompletableFuture.failedFuture(new PermanentTransformException(
                            "record " + what + " has a null value and no bytes to transform (onAbsentMember: fail)"));
                }
                return onAbsentMemberOutcome(what, MemberKind.HEADER);
            }
            List<Payload> inputs = new ArrayList<>(targets.size());
            List<CompletionStage<Result<Payload>>> calls = new ArrayList<>(targets.size());
            for (int index : targets) {
                // header values are non-null here (null-valued occurrences were filtered out)
                Payload payload = Payload.ofBytes(headers.get(index).value());
                inputs.add(payload);
                calls.add(viaCall(payload, what, payloadContext));
            }
            return CompletableFuture.allOf(calls.toArray(new CompletableFuture[0])).thenApply(ignored -> {
                List<HeaderView> resultHeaders = new ArrayList<>(headers);
                List<Integer> drop = new ArrayList<>(); // indices into targets whose occurrence ends absent
                boolean changed = false;
                boolean clearAll = false;
                for (int t = 0; t < targets.size(); t++) {
                    Result<Payload> outcome = calls.get(t).toCompletableFuture().join();
                    switch (outcome) {
                        case Result.Clear<Payload> clear -> clearAll = true;
                        case Result.Problems<Payload> problems -> throw problemsFailure(problems, what); // unreachable: viaCall maps Problems to a permanent failure
                        case Result.Value<Payload> value -> {
                            Payload out = value.root();
                            if (out == inputs.get(t)) {
                                continue;
                            }
                            if (out instanceof Payload.Null) {
                                drop.add(t);
                                changed = true;
                                continue;
                            }
                            ByteBuffer replacement = ByteBuffer.wrap(toByteArray(out.bytes())).asReadOnlyBuffer();
                            resultHeaders.set(targets.get(t), new HeaderView(name, replacement));
                            changed = true;
                        }
                    }
                }
                if (clearAll) {
                    // "ensure the header target is absent": every occurrence with the name, valued and null-valued
                    return removeHeadersEdit(name);
                }
                if (!changed) {
                    return new StepEdit(RecordEdit.keep());
                }
                // occurrences that voted absent are removed, highest index first
                List<Integer> dropIndices = drop.stream().map(targets::get).sorted(java.util.Comparator.reverseOrder()).toList();
                for (int index : dropIndices) {
                    resultHeaders.remove(index);
                }
                return new StepEdit(RecordEdit.builder().headers(HeaderEdits.replaceWith(resultHeaders)).build());
            });
        }

        private CompletionStage<StepOutcome> onAbsentMemberOutcome(String what, MemberKind kind) {
            return switch (onAbsentMember) {
                case SKIP -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
                case FAIL -> CompletableFuture.failedFuture(new PermanentTransformException(
                        "record member " + what + " is absent and onAbsentMember: fail"));
                case CLEAR -> CompletableFuture.completedFuture(switch (kind) {
                    case KEY, VALUE -> new StepEdit(RecordEdit.keep());
                    case HEADER -> removeHeadersEdit(Objects.requireNonNull(target.headerName()));
                });
            };
        }

        private static StepEdit clearEdit(boolean key) {
            return new StepEdit(key
                    ? RecordEdit.builder().clearKey().build()
                    : RecordEdit.builder().clearValue().build());
        }

        private static StepEdit removeHeadersEdit(String name) {
            return new StepEdit(RecordEdit.builder().headers(h -> h.removeAll(name)).build());
        }

        @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null stages at runtime; fail with a legible message
        private CompletionStage<Result<Payload>> viaCall(Payload member, String what, PayloadContext payloadContext) {
            final CompletionStage<Result<Payload>> stage;
            try {
                stage = via.apply(member, payloadContext);
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(viaFailure(e, what));
            }
            if (stage == null) {
                return CompletableFuture.failedFuture(viaFailure(
                        new IllegalStateException("payload-scope plugin '" + viaPlugin + "' returned a null stage"), what));
            }
            return stage.handle((out, error) -> {
                if (error != null) {
                    throw viaFailure(unwrap(error), what);
                }
                if (out == null) {
                    throw viaFailure(
                            new IllegalStateException("payload-scope plugin '" + viaPlugin + "' completed with a null result"), what);
                }
                if (out instanceof Result.Problems<Payload> problems) {
                    throw problemsFailure(problems, what);
                }
                return out;
            });
        }

        /**
         * Maps a {@link Result.Problems} outcome — a member that failed parse-and-check, as data — to the same
         * permanent, stage-attributed failure a thrown stage exception would produce. Problems are never
         * temporary, never a client retry signal.
         */
        private PermanentTransformException problemsFailure(Result.Problems<Payload> problems, String what) {
            String joined = problems.problems().stream().map(ValidationProblem::toString)
                    .collect(java.util.stream.Collectors.joining("; "));
            return new PermanentTransformException(
                    "payload-scope plugin '" + viaPlugin + "' failed for record member '" + what + "': " + joined);
        }

        private TransformException viaFailure(Throwable cause, String what) {
            // The payload-scope contract is a categorisation channel: a step signals permanent vs temporary by
            // throwing a PermanentTransformException or a TemporaryTransformException (or any subclass), and the
            // machinery preserves the case. The failure is re-wrapped for attribution — the message names this
            // step's plugin and the record member, the original is the cause — but the case is never flipped.
            // Any other exception type is permanent, exactly as RecordFold.failureFor treats record-scope steps.
            String message = "payload-scope plugin '" + viaPlugin + "' failed for record member '" + what + "': " + cause;
            if (cause instanceof TemporaryTransformException) {
                return new TemporaryTransformException(message, cause);
            }
            return new PermanentTransformException(message, cause);
        }

        /**
         * The per-invocation record context handed to the nested payload-scope step: the topic, partition
         * index and client subject of the record being processed, and the headers as accumulated as of this step.
         * Read/write delegate to the stateless pass-through of {@link PayloadContext#simple()}.
         */
        private record RecordContext(String topic, Integer partition, Subject subject,
                                     List<HeaderView> headers)
                implements PayloadContext {

            private static final PayloadContext DELEGATE = PayloadContext.simple();

            @Override
            public List<HeaderView> headers() {
                // the stored list is already an unmodifiable copy (built by headerViews); hand out another
                // List.copyOf view so the internal representation never leaks
                return List.copyOf(headers);
            }

            @Override
            public <T> T read(Payload payload, PayloadCodec<T> codec) {
                return DELEGATE.read(payload, codec);
            }

            @Override
            public <T> Payload write(PayloadCodec<T> codec, T tree) {
                return DELEGATE.write(codec, tree);
            }
        }
    }
}
