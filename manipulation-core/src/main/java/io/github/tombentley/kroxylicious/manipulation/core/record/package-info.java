/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The record topic: views and edits over Kafka record batches, and the record-scope plugin contract built
 * on them — one record in, one outcome out. Mixed kinds by design: the package carries the read/edit layer
 * ({@link io.github.tombentley.kroxylicious.manipulation.core.record.BatchView},
 * {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordView}, the edit model), the resolved
 * form ({@link io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord}), the outcome types
 * ({@link io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome},
 * {@link io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit}) and the contract a record-scope
 * plugin implements ({@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService},
 * {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform},
 * {@link io.github.tombentley.kroxylicious.manipulation.core.record.StepInput},
 * {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext}) — the topic,
 * not a kind of thing.</p>
 *
 * <p><b>Audience and coverage.</b> This package is covered by the SPI-compatibility policy (it is part of
 * {@code manipulation.core.**}, minus the {@code core.internal} carve-out): from the freezing release, evolution
 * is additive-only. The views and edit model are also usable directly as a library, independent of the filter.
 * The engine — the bounded-window, ordered-emission driver that applies edits to produce new batches, and the
 * byte-splicing encoder behind it — lives in the {@code manipulation-filter} module, in the
 * {@code io.github.tombentley.kroxylicious.manipulation.filter.engine} package. The shared internals both sides
 * need sit in {@code io.github.tombentley.kroxylicious.manipulation.core.internal}, which is internal to the
 * project and never part of the plugin-facing contract.</p>
 *
 * <p>It contains:</p>
 * <ul>
 *   <li>read-only views — {@link io.github.tombentley.kroxylicious.manipulation.core.record.BatchView} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordView} — over record batches,</li>
 *   <li>the edit model — {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit},
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit} and their header/member flavours,
 *       along with {@link io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord}, the resolved
 *       form of a record after an edit has been applied.</li>
 *   <li>the record-scope contract — {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService}
 *       configures one {@link io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform} per
 *       configured step, invoked once per record;</li>
 *   <li>the outcome types — {@link io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome},
 *       sealed over {@link io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit} (the only
 *       outcome a step completes with). Failure is never a value: a step signals failure by throwing or by
 *       completing its stage exceptionally.</li>
 * </ul>
 *
 * <p>What a caller must know (the views and the edit model):</p>
 * <ul>
 *   <li>Everything derived from the wire buffer is valid only for the duration of the record's transform —
 *       views, buffers, {@link io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord}. Do not
 *       retain them, hand them to another thread, or use them after the transform returns.</li>
 *   <li>A manipulation that makes no edits emits the batches <em>byte-for-byte</em>; unedited records in an
 *       edited batch are spliced in with their original bytes. Record offsets, the producer id and epoch, the
 *       base sequence, the transactional flag and the partition leader epoch are not editable — they survive
 *       any edit the model permits. Control batches are copied verbatim, never decoded.</li>
 *   <li>All-keep input yields output identical to the input; edits to legacy (magic &lt; 2) batches, and
 *       timestamp shifts of delete-horizon batches, fail the batch rather than mis-encode it.</li>
 *   <li>The edit model is last-writer-wins per member within a record. {@code RecordEdit.keep()} is the
 *       identity. Where an edit does not change a record's headers, the resolved record carries the original
 *       record's header list object; anything beyond that (e.g. identity of members) is unspecified.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord} is, by contract,
 *       exactly what the encoder writes: every later step and the wire output observe the same bytes.</li>
 *   <li>Decompression is checked against a cap <em>before</em> offending bytes are materialised; exceeding the
 *       cap fails that batch, nothing is emitted for it.</li>
 * </ul>
 *
 * <p><b>The buffer-view contract.</b> Every {@code ByteBuffer} the contract hands out for reading — record keys and
 * values, header values, resolved key/value views — is an independent read-only view onto shared memory. Each
 * accessor call returns a fresh view positioned at 0; {@code position} and {@code limit} belong to the caller,
 * and repositioning, flipping or draining one returned view never affects any other view of the same bytes,
 * including the views returned by earlier or later calls. Content-modifying calls ({@code put} and friends,
 * {@code compact}) throw {@link java.nio.ReadOnlyBufferException}. The views share memory with the record block
 * and remain valid only for the duration of the record's transform — do not retain them, do not write through
 * them, do not hand them to another thread.</p>
 *
 * <p>What a caller must know (the record-scope contract):</p>
 * <ul>
 *   <li><b>Lifecycle.</b> {@code configure} is called once, at startup, on the startup thread — throw
 *       {@code PluginConfigurationException} to fail startup instead of running misconfigured. The configured
 *       transform is then invoked once per record. {@code close} is called at shutdown, after which the
 *       transform is never invoked again.</li>
 *   <li><b>Threading.</b> Transforms are invoked on the calling flow's assembly thread, sequentially with
 *       respect to the other steps for the same record — a step never overlaps another step for the same
 *       record. Steps for different records may run concurrently, so transform instances must be thread-safe
 *       and must not carry per-record mutable state; per-record state belongs in locals. The returned stage
 *       may be completed on any thread; do not block on the assembly thread — run slow work on your own
 *       executor and complete the stage when it finishes.</li>
 *   <li><b>Two invocation paths.</b> While no failure is pending, {@code transform} is invoked — the input is
 *       always edit-shaped. While a failure is pending, {@code transform} is <em>not</em> invoked;
 *       {@code recover} is. A step that does not override {@code recover} cannot see, attribute or erase a
 *       failure: the default completes exceptionally with the failure's cause, the standing failure keeps its
 *       origin attribution, and the pipeline continues. Override {@code recover} to absorb the failure — your
 *       edit folds on top of the edits accumulated before the failure, and the record carries on.</li>
 *   <li><b>Step ordering.</b> While no failure is pending, {@code transform} is invoked with the accumulated
 *       edits of the steps before this one. Your edit is composed onto theirs (scalars last-writer-wins; header
 *       patches concatenate in call order; a later wholesale header replacement supersedes all earlier header
 *       state). While a failure is standing, your {@code transform} is not called; {@code recover} is, and a
 *       {@code StepEdit} completing from it is folded on top of the edits accumulated before the failure and
 *       absorbs the failure. An edit may not assume it runs in any particular flow (produce, fetch) and must not
 *       infer one; whether a drop edit is permitted is decided by the flow, not by the step. A drop edit ends
 *       the step's pipeline: the flow decides whether the record is excised (fetch) or fails (produce), and no
 *       later step runs.</li>
 *   <li><b>The record context.</b> {@code StepInput.topic()}, {@code StepInput.partition()} and
 *       {@code StepInput.subject()} say where the record is and on whose behalf it is being processed:
 *       the topic name (already resolved for id-referenced topics), the 0-based partition index as carried
 *       by the message, and the client subject — INTO_CLUSTER, the producer the proxy is speaking for;
 *       OUT_OF_CLUSTER, the consumer. Anonymous clients see an anonymous subject (empty principals), never
 *       null. In a managed pipeline these values are always known. The subject type,
 *       {@code io.kroxylicious.identity.Subject}, is the stable kroxylicious identity model — the one type
 *       outside this project referenced by the record- and payload-scope contracts.</li>
 *   <li><b>The record metadata.</b> {@code StepInput.offset()}, {@code StepInput.timestamp()},
 *       {@code StepInput.sequence()} and {@code StepInput.sizeInBytes()} carry the wire record's metadata on
 *       every record: the absolute log offset and the timestamp exactly as carried by the message, the
 *       producer-assigned sequence number or -1 when the batch carries none (mirroring
 *       {@code RecordView#sequence()}), and the full on-wire size in bytes (unreliable for legacy
 *       magic &lt; 2 batches). Steps cannot change these values; they describe the record as read from the
 *       wire, not as it may have been edited.</li>
 *   <li><b>Views.</b> The batch view and everything obtained from {@code StepInput.resolved()} are valid
 *       only for the duration of the step invocation. Do not retain them, do not mutate them, do not hand
 *       them to another thread.</li>
 * </ul>
 *
 * <p>What a caller must <em>not</em> assume:</p>
 * <ul>
 *   <li>Exception types are a categorisation channel, not free-form. A step signals permanent versus
 *       temporary failure by throwing {@link io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException}
 *       or {@link io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException} (or a
 *       subclass of either); the calling machinery preserves the categorisation, and any other exception type
 *       is treated as permanent. The specific stack and attribution wrapping applied across the boundary —
 *       which wrapper carries which message, how deep the stack is — is unspecified beyond the
 *       categorisation. Never catch across the boundary for control flow and never rely on message text.</li>
 *   <li>{@code resolved()} is not a function on a failure: there is no pending-outcome query at all. While a
 *       failure is pending your {@code transform} is not called; {@code recover} receives the failure as an
 *       argument, and inside it {@code resolved()} resolves the edits accumulated before the failure — the
 *       degrade path sees the partially-built record. It throws {@code IllegalStateException} only when the
 *       accumulated edit drops the record.</li>
 *   <li>The number and size of records admitted before a transform completes is bounded but its exact value
 *       is unspecified; do not build back-pressure or batching decisions on it.</li>
 *   <li>The permitted subtypes of {@code StepOutcome} are fixed for the lifetime of an SPI major version;
 *       within one, exhaustive pattern matching without a default arm is safe. Beyond that, unspecified
 *       behaviour is unspecified on purpose, and may change without notice.</li>
 * </ul>
 *
 * <p>Everything here treats the source record block as read-only slices into the wire buffer; records and batches
 * are never mutated in place. The implementation builds on
 * {@code io.kroxylicious.kafka.common.record.internal.*} types, which Kroxylicious does not promise stability
 * for; projects consuming this package as a library should pin the Kroxylicious version they are compiled
 * against.</p>
 *
 * <p>Minimal shape of a step:</p>
 *
 * <pre>{@code
 * public final class InjectHeader implements RecordTransformService<InjectHeaderConfig> {
 *
 *     @Override
 *     public RecordTransform configure(InjectHeaderConfig config, RecordInitializationContext context)
 *             throws PluginConfigurationException {
 *         if (config.key() == null || config.key().isEmpty()) {
 *             throw new PluginConfigurationException("key must not be empty");
 *         }
 *         byte[] value = config.value().getBytes(StandardCharsets.UTF_8);
 *         return input -> {
 *             RecordEdit edit = RecordEdit.builder()
 *                     .headers(h -> h.addFirst(config.key(), value))
 *                     .build();
 *             return CompletableFuture.completedFuture(new StepEdit(edit));
 *         };
 *     }
 * }
 * }</pre>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.record;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
