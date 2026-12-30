/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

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

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderEdits;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig.Via;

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
 *       all cases; the nested step always sees one of the presence cases. A member that is not there
 *       (a tombstone, a keyless record, a null-valued header occurrence) is a {@link Payload.Null}; a member
 *       that exists but carries no bytes is a {@link Payload.Empty}; otherwise it is one of the byte-carrying
 *       cases ({@link Payload.Bytes}, {@link Payload.SchemaTagged} or {@link Payload.Tree}). What happens to
 *       the absent member is the nested step's business: a step that
 *       does not opt in to presence handling passes the case through unchanged — so the record goes on
 *       byte- and header-identical — and failing an absent member is opt-in, by composing a gate (prepend
 *       {@code FailOnNull} in a {@code Chain}) rather than by a configuration key on this step. The outcome is
 *       mapped at the write-back, kind-aware: {@code Value} sets the member's bytes (or the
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

    /** Content equality of two buffers, position-independent. */
    private static boolean contentEquals(ByteBuffer a, ByteBuffer b) {
        if (a.remaining() != b.remaining()) {
            return false;
        }
        ByteBuffer x = a.duplicate();
        ByteBuffer y = b.duplicate();
        while (x.hasRemaining()) {
            if (x.get() != y.get()) {
                return false;
            }
        }
        return true;
    }

    /** Content equality of a buffer and a byte array. */
    private static boolean contentEquals(ByteBuffer buffer, byte[] bytes) {
        if (buffer.remaining() != bytes.length) {
            return false;
        }
        ByteBuffer dup = buffer.duplicate();
        for (byte b : bytes) {
            if (dup.get() != b) {
                return false;
            }
        }
        return true;
    }

    /**
     * The framing header rewrite for an out-of-band (header-carried) framing, applied at the write-back.
     * <p>If the payload was produced from a header framing ({@code framing: header} in a deframing step ahead of
     * this one), this member's identity travels in a record header rather than in its bytes. The header stays on
     * the wire exactly as the pipeline leaves it — except it must carry the <em>current</em> carried identity:
     * when the pipeline changed it (a re-framing step, or a codec wrap), the stale id would lie to every
     * consumer that trusts the header. So every occurrence of the captured header is rewritten to the encoded
     * carried id. Two exceptions, both deliberate: a header absent from the accumulated view (some step removed
     * it) is not re-injected — the pipeline's explicit edit wins; and a header already carrying the carried id
     * is left untouched.</p>
     *
     * <p>For in-band framing (magic byte) there is nothing to do — the framing re-emits through the member's
     * bytes. Returns {@code null} when no rewrite is needed; otherwise the complete replacement header list.</p>
     */
    @edu.umd.cs.findbugs.annotations.Nullable
    private static List<HeaderView> framingHeaderRewrite(Payload out, List<HeaderView> headers) {
        Framing framing = out.framing();
        if (framing == null) {
            return null;
        }
        String header = framing.header();
        if (header == null) {
            return null;
        }
        io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId schemaId = out.schemaId();
        if (schemaId == null) {
            return null; // defensive — nothing sensible to encode
        }
        byte[] encoded = framing.encode(schemaId);
        boolean anyPresent = false;
        boolean anyStale = false;
        for (HeaderView occurrence : headers) {
            if (!occurrence.name().equals(header)) {
                continue;
            }
            anyPresent = true;
            ByteBuffer value = occurrence.value();
            if (value == null || !contentEquals(value, encoded)) {
                anyStale = true;
            }
        }
        if (!anyPresent || !anyStale) {
            // absent (removed in the pipeline) or already carrying the carried id — nothing to inject or rewrite
            return null;
        }
        // rewrite every occurrence uniformly, so the wire never carries a contradictory pair
        List<HeaderView> rewritten = new ArrayList<>(headers);
        for (int i = 0; i < rewritten.size(); i++) {
            if (rewritten.get(i).name().equals(header)) {
                rewritten.set(i, new HeaderView(header, ByteBuffer.wrap(java.util.Arrays.copyOf(encoded, encoded.length))
                        .asReadOnlyBuffer()));
            }
        }
        return rewritten;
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
            String what = key ? "key" : "value";
            // the absent member flows through the pipeline as a Null member — visible to the stage, never skipped
            Payload in = member == null ? Payload.Null.INSTANCE : Payload.ofBytes(member);
            boolean absent = member == null;
            return viaCall(in, what, payloadContext).thenApply(result -> {
                switch (result) {
                    case Result.Clear<Payload> clear -> {
                        // "ensure the targeted member is absent"; an already-absent key/value is a no-op
                        return absent ? new StepEdit(RecordEdit.keep()) : clearEdit(key);
                    }
                    case Result.Value<Payload> value -> {
                        Payload out = value.root();
                        if (out == in) {
                            return new StepEdit(RecordEdit.keep());
                        }
                        if (out instanceof Payload.Null) {
                            // the stage voted the member ends absent (an absent member's argument is the
                            // singleton Null and an out of Null is reference-identical, so this arm is
                            // reachable only when the member exists)
                            return clearEdit(key);
                        }
                        boolean memberChanged = member == null || !contentEquals(out.bytes(), member);
                        List<HeaderView> rewrittenHeaders = framingHeaderRewrite(out, resolved.headers());
                        if (!memberChanged && rewrittenHeaders == null) {
                            // D7: the member's bytes did not change — the record is not reassembled
                            return new StepEdit(RecordEdit.keep());
                        }
                        RecordEdit.Builder edit = RecordEdit.builder();
                        if (memberChanged) {
                            ByteBuffer bytes = ByteBuffer.wrap(toByteArray(out.bytes()));
                            if (key) {
                                edit.key(bytes);
                            }
                            else {
                                edit.value(bytes);
                            }
                        }
                        if (rewrittenHeaders != null) {
                            edit.headers(HeaderEdits.replaceWith(rewrittenHeaders));
                        }
                        return new StepEdit(edit.build());
                    }
                    case Result.Problems<Payload> problems -> throw problemsFailure(problems, what); // unreachable: viaCall maps Problems to a permanent failure
                }
            });
        }

        private CompletionStage<StepOutcome> applyHeader(ResolvedRecord resolved, PayloadContext payloadContext) {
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
                // a null-valued occurrence is a Null member; a zero-byte valued occurrence is Empty; otherwise a byte-carrying case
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
                            Payload in0 = inputs.get(t);
                            if (!(in0 instanceof Payload.Null) && !(out instanceof Payload.Null)
                                    && contentEquals(out.bytes(), in0.bytes())) {
                                continue; // per-occurrence byte equality: unchanged (D7)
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
                    // "ensure the header target is absent": every occurrence with the name — valued and null-valued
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

            @Override
            public <T> Payload writeFramed(PayloadCodec<T> codec, T tree, ByteBuffer originalMember) {
                return DELEGATE.writeFramed(codec, tree, originalMember);
            }
        }
    }
}
