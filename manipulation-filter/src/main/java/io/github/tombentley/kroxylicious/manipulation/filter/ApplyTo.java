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

import io.github.tombentley.kroxylicious.manipulation.filter.ApplyToConfig.Via;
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

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The bridge between the record scope and the payload scope: applies a nested payload-scope step to one record
 * member — the key, the value, or every header with an exact, configured name — inside an otherwise record-scope
 * pipeline.
 *
 * <ul>
 *   <li><b>Target.</b> {@code recordMember: recordKey | recordValue | headersWithKey(<name>)}. The header
 *       form matches the exact name, never a pattern; every occurrence (including duplicates) is
 *       transformed.</li>
 *   <li><b>Presence.</b> Every targeted member — every occurrence, for headers — flows through the pipeline in
 *       all cases; the nested step always sees one of the three presence cases. A member that is not there
 *       (a tombstone, a keyless record, a null-valued header occurrence) is a {@link Payload.Null}; a member
 *       that exists but carries no bytes is a {@link Payload.Empty}; otherwise it is a
 *       {@link Payload.Present}. What happens to the absent member is the nested step's business: a step that
 *       does not opt in to presence handling passes the case through unchanged — so the record goes on
 *       byte- and header-identical — and failing an absent member is opt-in, by composing a gate (prepend
 *       {@code FailOnNull} in a {@code Chain}) rather than by a configuration key on this step. The outcome is
 *       mapped at the write-back, kind-aware: {@code Value(Present)} sets the member's bytes (or the
 *       occurrence's), {@code Value(Empty)} sets a zero-byte member (or occurrence), {@code Value(Null)} leaves
 *       the member absent (or drops the occurrence), and {@link Result.Clear} ensures the targeted member is
 *       absent — {@code clearKey()} / {@code clearValue()} for the key and value (a no-op when already absent),
 *       and, for a header target, every occurrence with the name is removed, valued and null-valued. See
 *       {@link Result} for the three cases and {@code Chain} for the {@code Clear} short-circuit.</li>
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
 *   <li><b>Header operations.</b> The nested step may ask the record context to append a header
 *       ({@code PayloadContext.appendHeader(name, value)} — a null value is legal and produces a null-valued
 *       header; the value is copied at the call site) or to remove the last occurrence of one
 *       ({@code PayloadContext.removeLastHeader(name)} — true when an occurrence was removed, false when none
 *       exists; false is a no-op, never a failure by itself). The operations are applied in call order and are
 *       folded into the member edit this step emits — as one edit — only on a {@code Result.Value} outcome;
 *       they are discarded wholesale on {@code Result.Problems}, on a thrown exception and on
 *       {@code Result.Clear}, exactly as the member's bytes are. {@code headers()} is <em>not</em> updated by
 *       these calls; it stays the as-of-this-step snapshot. Operations recorded by one chain link are visible
 *       to the links after it, and the fold happens once, at this bridge. The context is per record (one for
 *       the whole {@code transform} invocation), so for a header target — where the stage is invoked once per
 *       occurrence — an unconditional {@code appendHeader} stamps once per occurrence; a step that wants
 *       exactly-once-per-record semantics over a multi-occurrence target must arrange that itself (e.g. target
 *       {@code recordValue}/{@code recordKey} instead). A header operation whose member is itself the targeted
 *       header-occurrence votes absent: the drop wins (the occurrence is gone from the folded list) — stamping
 *       headers from a header-target member is legal, but the operations are applied to the post-drop list and
 *       can differ from what was observed mid-invocation.</li>
 *   <li><b>Identity.</b> A payload-scope step that returns its argument unchanged leaves the record untouched;
 *       if nothing changes, this step emits an edit equivalent to {@code RecordEdit.keep()}. Per occurrence, for
 *       a header target: an occurrence whose stage returns the occurrence's argument reference-identical is left
 *       unchanged; a whole step that clears nothing and sets nothing emits {@code RecordEdit.keep()}.</li>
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
        return new ApplyToTransform(config.recordMember(), config.via().plugin(), viaService, viaTransform);
    }

    @Override
    public void close(RecordTransform created) {
        if (created instanceof ApplyToTransform applyTo) {
            applyTo.close();
        }
    }

    @SuppressWarnings("unchecked")
    private static PayloadTransformService<Object> resolveVia(Via via, RecordInitializationContext context) {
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
    private static PayloadTransform configureVia(Via via,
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

    private static final class ApplyToTransform implements RecordTransform {

        private final RecordMemberTarget target;
        private final String viaPlugin;
        private final PayloadTransformService<Object> viaService;
        private final PayloadTransform via;

        private ApplyToTransform(RecordMemberTarget target, String viaPlugin,
                                 PayloadTransformService<Object> viaService, PayloadTransform via) {
            this.target = target;
            this.viaPlugin = viaPlugin;
            this.viaService = viaService;
            this.via = via;
        }

        @Override
        public CompletionStage<StepOutcome> transform(StepInput input) {
            // while a failure is standing this step is not invoked (recover is, instead); and a drop edit
            // ends the pipeline before any later step runs
            ResolvedRecord resolved = input.resolved();
            RecordContext payloadContext = recordContext(input, resolved);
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
         * is the stateless pass-through of {@link PayloadContext#simple()}. The context also accumulates the
         * header operations the step records while it runs; they are folded onto the emission (on a
         * {@code Result.Value} outcome) or discarded with the invocation (otherwise).
         */
        private static RecordContext recordContext(StepInput input, ResolvedRecord resolved) {
            return new RecordContext(input.topic(), input.partition(), input.subject(), resolved.headers());
        }

        private void close() {
            viaService.close(via);
        }

        private CompletionStage<StepOutcome> applyScalar(ResolvedRecord resolved, boolean key, RecordContext payloadContext) {
            ByteBuffer member = key ? resolved.key() : resolved.value();
            String what = key ? "key" : "value";
            // the absent member flows through the pipeline as a Null member — visible to the stage, never skipped
            Payload in = member == null ? Payload.Null.INSTANCE : Payload.ofBytes(member);
            boolean absent = member == null;
            return viaCall(in, what, payloadContext).thenApply(result -> {
                switch (result) {
                    case Result.Clear<Payload> clear -> {
                        // "ensure the targeted member is absent"; an already-absent key/value is a no-op.
                        // Clear discards the header operations accumulated by this invocation wholesale.
                        return absent ? new StepEdit(RecordEdit.keep()) : clearEdit(key);
                    }
                    case Result.Value<Payload> value -> {
                        Payload out = value.root();
                        if (out == in) {
                            return withHeaderOps(new StepEdit(RecordEdit.keep()), payloadContext);
                        }
                        if (out instanceof Payload.Null) {
                            // the stage voted the member ends absent (an absent member's argument is the
                            // singleton Null and an out of Null is reference-identical, so this arm is
                            // reachable only when the member exists)
                            return withHeaderOps(clearEdit(key), payloadContext);
                        }
                        ByteBuffer bytes = ByteBuffer.wrap(toByteArray(out.bytes()));
                        RecordEdit edit = key
                                ? RecordEdit.builder().key(bytes).build()
                                : RecordEdit.builder().value(bytes).build();
                        return withHeaderOps(new StepEdit(edit), payloadContext);
                    }
                    case Result.Problems<Payload> problems -> throw problemsFailure(problems, what); // unreachable: viaCall maps Problems to a permanent failure
                }
            });
        }

        private CompletionStage<StepOutcome> applyHeader(ResolvedRecord resolved, RecordContext payloadContext) {
            String name = Objects.requireNonNull(target.headerName());
            List<HeaderView> headers = resolved.headers();
            List<Integer> targets = new ArrayList<>();
            for (int i = 0; i < headers.size(); i++) {
                if (headers.get(i).name().equals(name)) {
                    targets.add(i);
                }
            }
            String what = "header '" + name + "'";
            if (targets.isEmpty()) {
                // no occurrence targets the pipeline; nothing to apply the step to
                return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
            }
            List<Payload> inputs = new ArrayList<>(targets.size());
            List<CompletionStage<Result<Payload>>> calls = new ArrayList<>(targets.size());
            for (int index : targets) {
                HeaderView header = headers.get(index);
                // a null-valued occurrence is a Null member; a zero-byte valued occurrence is Empty; otherwise Present
                Payload payload = header.value() == null ? Payload.Null.INSTANCE : Payload.ofBytes(header.value());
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
                                continue; // per-occurrence identity: unchanged
                            }
                            if (out instanceof Payload.Null) {
                                // the stage voted this occurrence ends absent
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
                    // "ensure the header target is absent": every occurrence with the name — valued and null-valued.
                    // Clear discards the header operations accumulated by this invocation wholesale.
                    return removeHeadersEdit(name);
                }
                if (!changed) {
                    return withHeaderOps(new StepEdit(RecordEdit.keep()), payloadContext);
                }
                // occurrences that voted absent are removed, highest index first
                List<Integer> dropIndices = drop.stream().map(targets::get).sorted(java.util.Comparator.reverseOrder()).toList();
                for (int index : dropIndices) {
                    resultHeaders.remove(index);
                }
                return withHeaderOps(new StepEdit(RecordEdit.builder().headers(HeaderEdits.replaceWith(resultHeaders)).build()),
                        payloadContext);
            });
        }

        private static StepEdit clearEdit(boolean key) {
            return new StepEdit(key
                    ? RecordEdit.builder().clearKey().build()
                    : RecordEdit.builder().clearValue().build());
        }

        /**
         * Folds the header operations accumulated by this invocation onto the emission: the member edit the
         * stage produced plus the operations applied in call order, as one edit. Emissions built on a
         * {@code Result.Value} outcome call this; on {@code Problems}, on a thrown exception and on
         * {@code Result.Clear} it is not called — the operations are discarded wholesale, the same
         * all-or-nothing rule the member's bytes follow. The fold is empty (the emission returned
         * reference-identical) when no operation was recorded.
         */
        private static StepEdit withHeaderOps(StepEdit emission, RecordContext context) {
            List<HeaderOp> ops = context.operations();
            if (ops.isEmpty()) {
                return emission;
            }
            HeaderEdits.Builder headerOps = HeaderEdits.builder();
            for (HeaderOp op : ops) {
                switch (op) {
                    case HeaderOp.AppendLast append -> headerOps.addLast(append.key(), append.value());
                    case HeaderOp.RemoveLast remove -> headerOps.removeLast(remove.key());
                }
            }
            RecordEdit headerOpsEdit = RecordEdit.builder().headers(headerOps.build()).build();
            return new StepEdit(emission.edit().andThen(headerOpsEdit));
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
         * One header operation recorded by the nested step during one invocation, in call order. Applied to the
         * member emission at fold time; also applied to a working copy on each call so
         * {@code removeLastHeader} can report truthfully.
         */
        private sealed interface HeaderOp {
            /** Append {@code value} (bytes copied at the call site; null = null-valued occurrence) under {@code key}. */
            record AppendLast(String key, @Nullable byte[] value) implements HeaderOp {
                public AppendLast {
                    value = value == null ? null : value.clone();
                }

                @Override
                public @Nullable byte[] value() {
                    return value == null ? null : value.clone();
                }
            }

            /** Remove the last occurrence of {@code key} by list order. */
            record RemoveLast(String key) implements HeaderOp {}
        }

        /**
         * The per-invocation record context handed to the nested payload-scope step: the topic, partition
         * index and client subject of the record being processed, and the headers as accumulated as of this step.
         * Read/write delegate to the stateless pass-through of {@link PayloadContext#simple()}. Header operations
         * recorded through {@link PayloadContext#appendHeader} / {@link PayloadContext#removeLastHeader} are
         * accumulated here, in call order, against a working copy of the resolved header list; the working copy
         * is discarded with the invocation and the operations are folded onto the emission by {@link #withHeaderOps}.
         */
        private static final class RecordContext implements PayloadContext {

            private static final PayloadContext DELEGATE = PayloadContext.simple();

            private final String topic;
            private final Integer partition;
            private final Subject subject;
            private final List<HeaderView> headers; // the as-of-this-step snapshot handed out by headers()
            private final List<HeaderView> working; // resolved headers with the recorded ops applied in call order
            private final List<HeaderOp> ops = new ArrayList<>();

            private RecordContext(String topic, Integer partition, Subject subject, List<HeaderView> headers) {
                this.topic = topic;
                this.partition = partition;
                this.subject = subject;
                this.headers = List.copyOf(headers);
                this.working = new ArrayList<>(this.headers);
            }

            /** The operations recorded so far, in call order. */
            List<HeaderOp> operations() {
                return ops;
            }

            @Override
            public String topic() {
                return topic;
            }

            @Override
            public Integer partition() {
                return partition;
            }

            @Override
            public Subject subject() {
                return subject;
            }

            @Override
            public List<HeaderView> headers() {
                // the stored list is already an unmodifiable copy; hand out another List.copyOf view so the
                // internal representation never leaks
                return List.copyOf(headers);
            }

            @Override
            public void appendHeader(String key, @Nullable byte[] value) {
                requireKey(key);
                byte[] copy = value == null ? null : value.clone();
                ops.add(new HeaderOp.AppendLast(key, copy));
                working.add(new HeaderView(key, copy == null ? null : ByteBuffer.wrap(copy).asReadOnlyBuffer()));
            }

            @Override
            public boolean removeLastHeader(String key) {
                requireKey(key);
                for (int i = working.size() - 1; i >= 0; i--) {
                    if (working.get(i).name().equals(key)) {
                        working.remove(i);
                        ops.add(new HeaderOp.RemoveLast(key));
                        return true;
                    }
                }
                // record the no-op removal anyway so the fold replays the same sequence the working copy saw
                ops.add(new HeaderOp.RemoveLast(key));
                return false;
            }

            @Override
            public <T> T read(Payload payload, PayloadCodec<T> codec) {
                return DELEGATE.read(payload, codec);
            }

            @Override
            public <T> Payload write(PayloadCodec<T> codec, T tree) {
                return DELEGATE.write(codec, tree);
            }

            private static void requireKey(String key) {
                if (key == null || key.isEmpty()) {
                    throw new IllegalArgumentException("header key must be non-null and non-empty");
                }
            }
        }
    }
}
