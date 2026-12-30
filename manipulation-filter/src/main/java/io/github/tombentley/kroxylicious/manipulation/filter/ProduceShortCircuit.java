/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.protocol.Errors;

import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the produce response the proxy sends to the client when a manipulation fails and the terminal error
 * policy for the failure is {@code respond}, mirroring KIP-467 (record validation). The broker never sees the
 * produce request; every partition of the request is answered:
 *
 * <ul>
 *   <li>a guilty partition whose failure is permanent carries {@code INVALID_RECORD} and one
 *       {@code recordErrors} entry naming the offending record (its position within its batch, 0-based, in
 *       wire order) and the failure message. {@code recordErrors} requires produce v8+; it is set
 *       unconditionally and is silently absent from the wire on earlier versions;</li>
 *   <li>a guilty partition whose failure is a temporary failure carries {@code UNKNOWN_SERVER_ERROR} and no
 *       {@code recordErrors}; the broker never saw the request and the client may retry;</li>
 *   <li>every other (non-guilty) partition carries {@code INVALID_RECORD} when any permanent failure exists in
 *       the request — fail-closed: the client must not consider its data written — or {@code UNKNOWN_SERVER_ERROR}
 *       when every failure is a temporary failure, so the whole request may be retried;</li>
 *   <li>the topic identification mechanism of the request is preserved per topic (name, topic id, or both).</li>
 * </ul>
 *
 * <p>Failures unattributable to a step fail the whole message before this builder is called; every failure this
 * builder sees is attributable and carries the position of the failed record within its batch.</p>
 */
final class ProduceShortCircuit {

    private static final String ELSEWHERE_PERMANENT = "A record in another topic-partition of this request failed manipulation; the request was not forwarded";
    private static final String ELSEWHERE_TEMPORARY = "A manipulation in another topic-partition of this request failed temporarily; the request was not forwarded and may be retried";

    private ProduceShortCircuit() {
        // utility class
    }

    private record FailureKey(String topicName, int partitionIndex) {}

    /**
     * Builds the short-circuit response for a produce request whose manipulations failed with the
     * {@code respond} policy.
     * @param request the produce request that was intercepted (never null)
     * @param failures the failed partitions (never null, never empty)
     * @param resolveTopicName resolves a request topic to its name, or null when it cannot be resolved (topic-id
     *                         requests with a failed id mapping); never null
     * @return the response to send to the client (never null)
     */
    static ProduceResponseData build(ProduceRequestData request,
                                     List<PartitionOutcome> failures,
                                     TopicNameResolver resolveTopicName) {
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(failures, "failures must not be null");
        Objects.requireNonNull(resolveTopicName, "resolveTopicName must not be null");
        if (failures.isEmpty()) {
            throw new IllegalArgumentException("a short-circuit response needs at least one failure");
        }

        Map<FailureKey, PartitionOutcome> failureByKey = new HashMap<>();
        for (PartitionOutcome failure : failures) {
            failureByKey.put(new FailureKey(failure.item().topicName(), failure.item().partitionIndex()), failure);
        }
        boolean anyPermanent = failures.stream().anyMatch(ProduceShortCircuit::isPermanent);

        ProduceResponseData response = new ProduceResponseData();
        ProduceResponseData.TopicProduceResponseCollection responses = new ProduceResponseData.TopicProduceResponseCollection();
        for (ProduceRequestData.TopicProduceData topic : request.topicData()) {
            ProduceResponseData.TopicProduceResponse topicResponse = new ProduceResponseData.TopicProduceResponse()
                    .setName(topic.name())
                    .setTopicId(topic.topicId());
            String resolvedName = resolveTopicName.resolve(topic);
            List<ProduceResponseData.PartitionProduceResponse> partitionResponses = new ArrayList<>(topic.partitionData().size());
            for (ProduceRequestData.PartitionProduceData partition : topic.partitionData()) {
                PartitionOutcome failure = resolvedName == null
                        ? null
                        : failureByKey.get(new FailureKey(resolvedName, partition.index()));
                partitionResponses.add(partitionResponse(partition, failure, anyPermanent));
            }
            topicResponse.setPartitionResponses(partitionResponses);
            responses.add(topicResponse);
        }
        response.setResponses(responses);
        return response;
    }

    private static ProduceResponseData.PartitionProduceResponse partitionResponse(ProduceRequestData.PartitionProduceData partition,
                                                                                  @Nullable PartitionOutcome failure,
                                                                                  boolean anyPermanent) {
        ProduceResponseData.PartitionProduceResponse response = new ProduceResponseData.PartitionProduceResponse()
                .setIndex(partition.index());
        if (failure == null) {
            if (anyPermanent) {
                return response.setErrorCode(Errors.INVALID_RECORD.code()).setErrorMessage(ELSEWHERE_PERMANENT);
            }
            return response.setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code()).setErrorMessage(ELSEWHERE_TEMPORARY);
        }
        if (isPermanent(failure)) {
            response.setErrorCode(Errors.INVALID_RECORD.code());
            response.setErrorMessage(failureMessage(failure));
            if (failure.error() instanceof FoldFailureException fold) {
                response.setRecordErrors(List.of(new ProduceResponseData.BatchIndexAndErrorMessage()
                        .setBatchIndex(fold.recordIndexInBatch())
                        .setBatchIndexErrorMessage(failureMessage(failure))));
            }
            // an unattributable failure names no batch; recordErrors is omitted rather than fabricated
        }
        else {
            response.setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code());
            response.setErrorMessage(failureMessage(failure));
        }
        return response;
    }

    private static boolean isPermanent(PartitionOutcome failure) {
        Throwable error = failure.error();
        Throwable cause = error instanceof FoldFailureException fold ? fold.failure().cause() : error;
        return !(cause instanceof TemporaryTransformException);
    }

    private static String failureMessage(PartitionOutcome failure) {
        Throwable error = failure.error();
        if (error instanceof FoldFailureException fold) {
            return fold.getMessage();
        }
        String message = error.getMessage();
        return message != null ? message : error.getClass().getName();
    }

    /**
     * Resolves a produce-request topic to its name (null when unresolvable).
     */
    @FunctionalInterface
    interface TopicNameResolver {

        /**
         * Resolves the topic.
         * @param topic the request topic (never null)
         * @return the resolved name, or null when it cannot be resolved
         */
        @Nullable
        String resolve(ProduceRequestData.TopicProduceData topic);
    }
}
