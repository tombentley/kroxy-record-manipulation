/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.util.concurrent.CompletionStage;

/**
 * Applies one payload-scope step to one member of a record: one in, one out. A record member is one of the
 * record's key, its value, or one of its headers. A step may rewrite the payload — masking, redaction,
 * encryption, format conversion — or observe it and change nothing.
 * Steps never see an absent member; the calling machinery skips record members that are not there.
 *
 * <p>Invoked once per member per payload, sequentially with respect to the steps before and after it for the
 * same member — a step never overlaps another step for the same member. Steps for different members (or records)
 * may run concurrently, so implementations must be thread-safe and must not keep per-member state on the
 * instance.</p>
 *
 * <p>The returned stage may be completed on any thread; do not block the calling thread. If the work is slow
 * or asynchronous, do it on your own executor and complete the stage when it finishes. Returning {@code null}
 * fails the member's processing, as does completing the stage exceptionally; a step that has nothing to do
 * returns a completed stage carrying its argument, reference-identical.</p>
 *
 * <p>Everything a step receives — the payload, its buffers, the trees — is valid only until the enclosing
 * record's processing completes; none of it may be retained, and nothing may be handed to another thread.</p>
 */
@FunctionalInterface
public interface PayloadTransform {

    /**
     * Applies this step to the given member's payload.
     * @param member the member's payload (never null)
     * @param context the seam for reading and re-encoding the payload (never null)
     * @return a stage completing with the new payload (never null)
     */
    CompletionStage<Payload> apply(Payload member, PayloadContext context);
}
