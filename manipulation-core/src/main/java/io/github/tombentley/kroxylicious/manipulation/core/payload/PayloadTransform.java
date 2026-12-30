/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.concurrent.CompletionStage;

/**
 * Applies one payload-scope step to one member of a record: one in, one out. A record member is one of the
 * record's key, its value, or one of its headers. A step may rewrite the payload — masking, redaction,
 * encryption, format conversion — or observe it and change nothing.
 *
 * <p>Steps always see one of the {@link Payload} cases: {@link Payload.Null} when the member is absent
 * (a tombstone, a keyless record, a null-valued header occurrence), {@link Payload.Empty} when the member
 * exists but carries no bytes, or one of the byte-carrying cases otherwise ({@link Payload.Bytes},
 * {@link Payload.SchemaTagged} or {@link Payload.Tree}). There is no "absent members are skipped":
 * absence is the member's case, visible to the stage itself. A stage that does not opt in to presence handling
 * passes the case through unchanged — {@code Null} in, {@code Null} out — and the record goes on unchanged.</p>
 *
 * <p>Invoked once per member per payload, sequentially with respect to the steps before and after it for the
 * same member — a step never overlaps another step for the same member. Steps for different members (or records)
 * may run concurrently, so implementations must be thread-safe and must not keep per-member state on the
 * instance.</p>
 *
 * <p>The returned stage completes with a {@link Result}: {@link Result.Value} carrying the member's post-step
 * payload (the argument returned reference-identical means "no change"), {@link Result.Problems} (a member that
 * failed parse-and-check — mapped to a permanent, stage-attributed failure by the bridging machinery, exactly as
 * a thrown stage exception is), or {@link Result.Clear} ("ensure the targeted member is absent" — not an error,
 * not attributed, mapped kind-aware by the bridging machinery: {@code RecordEdit.clearKey()} /
 * {@code RecordEdit.clearValue()} for key and value, {@code HeaderEdits.removeAll(name)} — valued and null-valued
 * occurrences — for a header target).</p>
 *
 * <p>The returned stage may be completed on any thread; do not block the calling thread. If the work is slow
 * or asynchronous, do it on your own executor and complete the stage when it finishes. Returning {@code null}
 * fails the member's processing, as does completing the stage exceptionally; a step that has nothing to do
 * returns a completed stage carrying {@code Result.value(member)}, reference-identical. A step signals permanent
 * vs temporary failure by throwing (or completing with) a {@code PermanentTransformException} /
 * {@code TemporaryTransformException} (or subclass); any other exception type is permanent.</p>
 *
 * <p>Everything a step receives — the payload, its buffers, the trees — is valid only until the enclosing
 * record's processing completes; none of it may be retained, and nothing may be handed to another thread.</p>
 */
@FunctionalInterface
public interface PayloadTransform {

    /**
     * Applies this step to the given member's payload.
     * @param member the member's payload — one of {@link Payload.Null}, {@link Payload.Empty}, {@link Payload.Bytes}, {@link Payload.SchemaTagged}, {@link Payload.Tree} (never null)
     * @param context the seam for reading and re-encoding the payload (never null)
     * @return a stage completing with the outcome (never null; a {@link Result.Value}, {@link Result.Problems} or {@link Result.Clear})
     */
    CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context);
}
