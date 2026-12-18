/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The record-scope plugin contract for record manipulation: one record in, one outcome out. A plugin
 * implements {@link io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService}, and the
 * framework configures one {@link io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform} per
 * configured step and applies it to every record, in configured order, after the steps before it.</p>
 *
 * <p>What a caller must know:</p>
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
 *   <li><b>The outcome of a step</b> is a {@link io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome}:
 *       {@link io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit} — the changes to make
 *       ({@code RecordEdit.keep()} for "no change"). Failure is never a value: a step signals failure by
 *       throwing or by completing its stage exceptionally, and the framework turns that into a failure report
 *       attributed to this step. Returning {@code null} fails the record.</li>
 *   <li><b>Step ordering.</b> While no failure is pending, {@code transform} is invoked with the accumulated
 *       edits of the steps before this one. Your edit is composed onto theirs (scalars last-writer-wins; header
 *       patches concatenate in call order; a later wholesale header replacement supersedes all earlier header
 *       state). While a failure is standing, your {@code transform} is not called; {@code recover} is, and a
 *       {@code StepEdit} completing from it is folded on top of the edits accumulated before the failure and
 *       absorbs the failure. An edit may not assume it runs in any particular flow (produce, fetch) and must not
 *       infer one; whether a drop edit is permitted is decided by the flow, not by the step. A drop edit ends
 *       the step's pipeline: the flow decides whether the record is excised (fetch) or fails (produce), and no
 *       later step runs.</li>
 *   <li><b>The record context.</b> {@code StageInput.topic()}, {@code StageInput.partition()} and
 *       {@code StageInput.subject()} say where the record is and on whose behalf it is being processed:
 *       the topic name (already resolved for id-referenced topics), the 0-based partition index as carried
 *       by the message, and the client subject — INTO_CLUSTER, the producer the proxy is speaking for;
 *       OUT_OF_CLUSTER, the consumer. Anonymous clients see an anonymous subject (empty principals), never
 *       null. In a managed pipeline these values are always known. The subject type,
 *       {@code io.kroxylicious.identity.Subject}, is the stable kroxylicious identity model — the one type
 *       outside this project referenced by the record- and payload-scope contracts.</li>
 *   <li><b>The record metadata.</b> {@code StageInput.offset()}, {@code StageInput.timestamp()},
 *       {@code StageInput.sequence()} and {@code StageInput.sizeInBytes()} carry the wire record's metadata on
 *       every record: the absolute log offset and the timestamp exactly as carried by the message, the
 *       producer-assigned sequence number or -1 when the batch carries none (mirroring
 *       {@code RecordView#sequence()}), and the full on-wire size in bytes (unreliable for legacy
 *       magic &lt; 2 batches). Steps cannot change these values; they describe the record as read from the
 *       wire, not as it may have been edited.</li>
 *   <li><b>Views.</b> The batch view and everything obtained from {@code StageInput.resolved()} are valid
 *       only for the duration of the step invocation. Do not retain them, do not mutate them, do not hand
 *       them to another thread.</li>
 * </ul>
 *
 * <p>What a caller must <em>not</em> assume:</p>
 * <ul>
 *   <li>Exception types are a categorisation channel, not free-form. A step signals permanent versus
 *       temporary failure by throwing {@link io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException}
 *       or {@link io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException} (or a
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
 * <p>Minimal shape of a step:</p>
 *
 * <pre>{@code
 * public final class InjectHeader implements RecordTransformService<InjectHeader.Config> {
 *
 *     public record Config(String key, String value) { }
 *
 *     @Override
 *     public RecordTransform configure(Config config, TransformInitializationContext context)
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
package io.github.tombentley.kroxylicious.manipulation.spi.record;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
