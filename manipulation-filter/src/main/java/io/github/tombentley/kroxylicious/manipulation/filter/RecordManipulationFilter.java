/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.slf4j.Logger;

import io.micrometer.core.instrument.Counter;

import io.kroxylicious.identity.Identity;
import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.ShareFetchResponseData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.proxy.filter.FetchResponseFilter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.ShareFetchResponseFilter;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.filter.budget.InflightBudget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.BatchTransform;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordEditor;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.RecordFrames;
import io.github.tombentley.kroxylicious.manipulation.filter.engine.TransformOptions;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * A filter that selects records ({@code when}) and rewrites them ({@code then}). Matching partitions are
 * transformed per partition by the records transform engine; unmatched records are forwarded verbatim.
 *
 * <p>Resource control: a message that matches a manipulation is processed only after reserving an estimated
 * number of bytes from a process-wide inflight budget (compressed batches reserved at
 * {@code compressed × compressionRatio}, plus headroom for the encoded output); the reservation is released
 * when the whole operation — transformation and forwarding alike — completes. When the budget is exhausted the
 * returned future does not complete yet, so the proxy pauses reading from the client (or the broker) until
 * capacity is released — over-subscription throttles, it never fails a record and never grows memory without
 * bound. Messages that match no manipulation are never charged. Separately, each batch decodes under a hard cap
 * on decompressed record bytes and on records per batch; a batch over a cap fails the transform, fail-closed.</p>
 *
 * <p>Robustness rules carried into every message path (produce request, fetch response, share-fetch response):</p>
 * <ul>
 *   <li>a partition carrying {@code null} records (error results, abort markers on the produce path) is passed
 *       through untouched;</li>
 *   <li>when the proxy cannot resolve the name of a topic identified by id (produce v13+, fetch v13+), the
 *       affected topic is left untouched: the mapping failure is counted and logged, and the topic matches no
 *       manipulation;</li>
 *   <li>an unresolvable topic name never reaches a matcher predicate;</li>
 *   <li>control batches are always copied through verbatim;</li>
 *   <li>a manipulation with no batch edit and no steps is an all-keep manipulation: matched records pass
 *       through byte-for-byte;</li>
 * </ul>
 *
 * <p>Failure handling — the {@code onError} policy in effect for the failing manipulation:</p>
 * <ul>
 *   <li>{@code fail} (the default): the whole message fails and nothing is forwarded or written back; the
 *       connection is closed by the proxy; nothing partial is emitted;</li>
 *   <li>{@code respond}: the broker never sees the produce request — every partition of it is answered with an
 *       error (KIP-467). On fetch/share-fetch responses, each failed partition is rewritten with no records and
 *       an error code; sibling partitions deliver normally;</li>
 *   <li>{@code passthrough}: the failing manipulation contributes nothing to the record — its edits are discarded
 *       and the failure is logged and counted; the remaining manipulations still apply, on the record as of the
 *       start of the failed manipulation (single matching manipulation: the record is forwarded untouched);</li>
 *   <li>{@code drop} (fetch direction only): the record is excised (the failure is logged and counted);</li>
 *   <li>a failure unattributable to a step (a plugin bug, an engine failure) always fails the message, whatever
 *       the configured policies are;</li>
 *   <li>if any partition of a produce request fails with {@code fail}, the whole request fails even if other
 *       partitions would have been answered per another policy;</li>
 *   <li>record-axis steps run in order per record; a step's record is attributed to the failing step
 *       (pipeline index + plugin name), and every failure is logged and counted
 *       ({@code manipulation.errors{policy,category}}); every absorption — by a step's {@code recover} or by the
 *       terminal policy — is logged and counted with the absorber's configured name
 *       ({@code manipulation.absorbed{absorber,category}}).</li>
 * </ul>
 */
public final class RecordManipulationFilter implements
        ProduceRequestFilter,
        FetchResponseFilter,
        ShareFetchResponseFilter {

    private static final Logger LOGGER = getLogger(RecordManipulationFilter.class);

    private final Init init;

    private final TransformOptions options;

    private final InflightBudget budget;

    /**
     * Creates the filter; called by {@code RecordManipulation#createFilter} once per connection.
     * @param init the compiled manipulations and services from initialization (never null)
     * @param executor the filter-dispatch executor of the connection (never null)
     * @throws NullPointerException if {@code init} or {@code executor} is null
     */
    public RecordManipulationFilter(Init init, Executor executor) {
        this.init = Objects.requireNonNull(init, "init must not be null");
        Objects.requireNonNull(executor, "executor must not be null");
        var resourceControl = init.resourceControl();
        this.options = TransformOptions.builder()
                .executor(executor)
                .windowSize(init.windowSize())
                .maxDecompressedBatchBytes(resourceControl.decompressedBatchLimitBytes())
                .maxRecordsPerBatch(resourceControl.maxRecordsPerBatch())
                .build();
        this.budget = init.budget();
    }

    @Override
    public CompletionStage<RequestFilterResult> onProduceRequest(short apiVersion,
                                                                 RequestHeaderData header,
                                                                 ProduceRequestData request,
                                                                 FilterContext context) {
        List<Uuid> idsToResolve = request.topicData().stream()
                .filter(topicData -> isNameAbsent(topicData.name()))
                .map(ProduceRequestData.TopicProduceData::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Subject subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : request.topicData()) {
                String topicName = resolveTopicName(topicData.name(), topicData.topicId(), topicNameMapping,
                        Direction.INTO_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.INTO_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitionData()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // error/empty partitions carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, partitionData.index(), subject, records, matching,
                            partitionData::setRecords,
                            // the produce path never error-codes partitions; a failure short-circuits the whole request
                            errorCode -> {
                            }));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(request, topicNameMapping))
                        .log("ProduceRequest requires no manipulation");
                return context.forwardRequest(header, request);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(request, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("ProduceRequest may require manipulation");
            ErrorPolicy defaultPolicy = init.defaultErrorPolicy();
            return withBudget(workItems, () -> transformPartitions(workItems, context::createByteBufferOutputStream, clusterName, Direction.INTO_CLUSTER)
                    .thenCompose(outcomes -> {
                        List<PartitionOutcome> failures = failuresOf(outcomes);
                        if (failures.isEmpty()) {
                            writeBackAll(outcomes);
                            return context.forwardRequest(header, request);
                        }
                        if (failures.stream().anyMatch(failure -> failsWholeMessage(failure, defaultPolicy))) {
                            // something in this request must fail it: nothing is written back and nothing is forwarded
                            return CompletableFuture.failedFuture(failures.getFirst().error());
                        }
                        // every failure is respond-policy: the broker never sees this request (KIP-467)
                        return context.requestFilterResultBuilder()
                                .shortCircuitResponse(ProduceShortCircuit.build(request, failures,
                                        topic -> mappedName(topic.name(), topic.topicId(), topicNameMapping)))
                                .completed();
                    }));
        });
    }

    @Override
    public CompletionStage<ResponseFilterResult> onFetchResponse(short apiVersion,
                                                                 ResponseHeaderData header,
                                                                 FetchResponseData response,
                                                                 FilterContext context) {
        List<Uuid> idsToResolve = response.responses().stream()
                .filter(topicData -> isNameAbsent(topicData.topic()))
                .map(FetchResponseData.FetchableTopicResponse::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Subject subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : response.responses()) {
                String topicName = resolveTopicName(topicData.topic(), topicData.topicId(), topicNameMapping,
                        Direction.OUT_OF_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.OUT_OF_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitions()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // partitions carrying an error carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, partitionData.partitionIndex(), subject, records, matching,
                            partitionData::setRecords,
                            errorCode -> {
                                partitionData.setRecords(null);
                                partitionData.setErrorCode(errorCode);
                            }));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                        .log("FetchResponse requires no manipulation");
                return context.forwardResponse(header, response);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("FetchResponse may require manipulation");
            return withBudget(workItems, () -> transformPartitions(workItems, context::createByteBufferOutputStream, clusterName, Direction.OUT_OF_CLUSTER)
                    .thenCompose(outcomes -> finishFetchResponse(outcomes, context, header, response)));
        });
    }

    @Override
    public CompletionStage<ResponseFilterResult> onShareFetchResponse(short apiVersion,
                                                                      ResponseHeaderData header,
                                                                      ShareFetchResponseData response,
                                                                      FilterContext context) {
        // ShareFetch identifies topics by id only: every topic needs the mapping.
        List<Uuid> idsToResolve = response.responses().stream()
                .map(ShareFetchResponseData.ShareFetchableTopicResponse::topicId)
                .filter(RecordManipulationFilter::isResolvableId)
                .distinct()
                .toList();
        return topicNames(context, idsToResolve).thenCompose(topicNameMapping -> {
            String clusterName = context.getVirtualClusterName();
            Subject subject = authenticatedSubject(context);
            List<PartitionWorkItem> workItems = new ArrayList<>();
            for (var topicData : response.responses()) {
                String topicName = resolveTopicName(null, topicData.topicId(), topicNameMapping,
                        Direction.OUT_OF_CLUSTER, clusterName);
                if (topicName == null) {
                    continue;
                }
                List<CompiledManipulation> matching = matchingManipulations(Direction.OUT_OF_CLUSTER, topicName, subject);
                if (matching.isEmpty()) {
                    continue;
                }
                for (var partitionData : topicData.partitions()) {
                    BaseRecords records = partitionData.records();
                    if (records == null) {
                        // partitions carrying an error carry no records; never inspect them
                        continue;
                    }
                    workItems.add(new PartitionWorkItem(topicName, partitionData.partitionIndex(), subject, records, matching,
                            partitionData::setRecords,
                            errorCode -> {
                                partitionData.setRecords(null);
                                partitionData.setErrorCode(errorCode);
                            }));
                }
            }
            if (workItems.isEmpty()) {
                LOGGER.atDebug()
                        .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                        .log("ShareFetchResponse requires no manipulation");
                return context.forwardResponse(header, response);
            }
            LOGGER.atDebug()
                    .addKeyValue("topics", () -> topicNames(response, topicNameMapping))
                    .addKeyValue("workItems", workItems.size())
                    .log("ShareFetchResponse may require manipulation");
            return withBudget(workItems, () -> transformPartitions(workItems, context::createByteBufferOutputStream, clusterName, Direction.OUT_OF_CLUSTER)
                    .thenCompose(outcomes -> finishShareFetchResponse(outcomes, context, header, response)));
        });
    }

    /**
     * Applies the failure outcomes of a fetch response's partitions: a partition whose failure fails the whole
     * message fails the response (nothing is forwarded); otherwise every respond-policy failure error-codes its
     * partition in place, siblings deliver, and the response is forwarded.
     */
    private CompletionStage<ResponseFilterResult> finishFetchResponse(List<PartitionOutcome> outcomes,
                                                                      FilterContext context,
                                                                      ResponseHeaderData header,
                                                                      FetchResponseData response) {
        return finishFetchStyleResponse(outcomes, () -> context.forwardResponse(header, response),
                () -> CompletableFuture.failedFuture(failuresOf(outcomes).getFirst().error()));
    }

    /**
     * Applies the failure outcomes of a share-fetch response's partitions; see {@link #finishFetchResponse}.
     */
    private CompletionStage<ResponseFilterResult> finishShareFetchResponse(List<PartitionOutcome> outcomes,
                                                                           FilterContext context,
                                                                           ResponseHeaderData header,
                                                                           ShareFetchResponseData response) {
        return finishFetchStyleResponse(outcomes, () -> context.forwardResponse(header, response),
                () -> CompletableFuture.failedFuture(failuresOf(outcomes).getFirst().error()));
    }

    private CompletionStage<ResponseFilterResult> finishFetchStyleResponse(List<PartitionOutcome> outcomes,
                                                                           java.util.function.Supplier<CompletionStage<ResponseFilterResult>> forward,
                                                                           java.util.function.Supplier<CompletionStage<ResponseFilterResult>> failMessage) {
        ErrorPolicy defaultPolicy = init.defaultErrorPolicy();
        List<PartitionOutcome> failures = failuresOf(outcomes);
        if (failures.isEmpty()) {
            writeBackAll(outcomes);
            return forward.get();
        }
        if (failures.stream().anyMatch(failure -> failsWholeMessage(failure, defaultPolicy))) {
            // something in this response must fail it: nothing is written back and nothing is forwarded
            return failMessage.get();
        }
        // every failure is respond-policy: error-code the guilty partitions; siblings deliver normally
        for (PartitionOutcome failure : failures) {
            failure.item().failPartition().accept(errorCodeFor(failure));
        }
        writeBackAll(outcomes);
        return forward.get();
    }

    /**
     * Acquires budget for the message, runs the message handling, and releases the budget when it completes — on
     * success and on every failure path alike. Grants are marshalled onto the assembly executor, so the body
     * always runs there; the release happens after the whole operation (including forwarding) completes.
     */
    private <T> CompletionStage<T> withBudget(List<PartitionWorkItem> workItems, Supplier<CompletionStage<T>> body) {
        var resourceControl = init.resourceControl();
        long charge = MessageCharge.of(workItems, resourceControl.compressionRatio(),
                resourceControl.outputToInputSizeRatio());
        return budget.acquire(charge)
                .thenComposeAsync(permit -> {
                    final CompletionStage<T> stage;
                    try {
                        stage = body.get();
                    }
                    catch (RuntimeException | Error e) {
                        // the body does synchronous work before any future exists (buffer allocation, metric
                        // registration, pipeline construction); losing the permit here leaks the bytes from the pool for good
                        permit.close();
                        throw e;
                    }
                    if (stage == null) {
                        permit.close();
                        throw new IllegalStateException("withBudget body returned a null stage");
                    }
                    return stage.whenComplete((result, error) -> permit.close());
                }, options.executor());
    }

    /**
     * Transforms each work item's records. Every partition completes — with its transformed records, or with
     * the error the transform failed with; a partition never completes exceptionally, so the returned list
     * covers every work item. Successful partitions are not written back here; the caller decides once the
     * policy for the whole message is known.
     */
    private CompletionStage<List<PartitionOutcome>> transformPartitions(List<PartitionWorkItem> workItems,
                                                                        IntFunction<ByteBufferOutputStream> bufferFactory,
                                                                        String clusterName,
                                                                        Direction direction) {
        ErrorPolicy defaultPolicy = init.defaultErrorPolicy();
        List<CompletableFuture<PartitionOutcome>> partitions = new ArrayList<>(workItems.size());
        for (PartitionWorkItem workItem : workItems) {
            ByteBufferOutputStream out = bufferFactory.apply(Math.max(workItem.records().sizeInBytes(), 1));
            BatchTransform batchTransform = batchTransformFor(workItem.manipulations());
            RecordEditor recordEditor = recordTransformFor(workItem, direction, options.executor(),
                    ManipulationMetrics.recordsCounter(clusterName, direction.name()), clusterName);
            CompletableFuture<PartitionOutcome> partition = CompletableFuture
                    .<MemoryRecords> completedFuture(null)
                    // the async terminal must be invoked on the assembly executor
                    .thenComposeAsync(ignored -> RecordFrames.of(workItem.records())
                            .applyAsync(batchTransform, recordEditor, out, options), options.executor())
                    .handle((records, error) -> {
                        if (error == null) {
                            return new PartitionOutcome(workItem, records);
                        }
                        PartitionOutcome failure = new PartitionOutcome(workItem, unwrapCompletion(error));
                        reportFailure(clusterName, direction, failure, defaultPolicy);
                        return failure;
                    })
                    .toCompletableFuture();
            partitions.add(partition);
        }
        return CompletableFuture.allOf(partitions.toArray(new CompletableFuture[0]))
                .thenApply(ignored -> partitions.stream().map(CompletableFuture::join).toList());
    }

    private void reportFailure(String clusterName, Direction direction, PartitionOutcome failure, ErrorPolicy defaultPolicy) {
        ErrorPolicy policy = terminalPolicyOf(failure, defaultPolicy);
        String category = categoryOf(failure);
        ManipulationMetrics.errorsCounter(clusterName, direction.name(), policy.policy().wire(), category).increment();
        Throwable error = failure.error();
        StepFailure stepFailure = error instanceof FoldFailureException fold ? fold.failure() : null;
        LOGGER.atWarn()
                .addKeyValue("topic", failure.item().topicName())
                .addKeyValue("partition", failure.item().partitionIndex())
                .addKeyValue("direction", direction.name())
                .addKeyValue("policy", policy.policy().wire())
                .addKeyValue("category", category)
                .addKeyValue("stepIndex", stepFailure != null ? stepFailure.stepIndex() : null)
                .addKeyValue("plugin", stepFailure != null ? stepFailure.pluginName() : null)
                .setCause(error)
                .log("Manipulation failed");
    }

    /**
     * Unwraps the {@code CompletionException} wrappers the {@code CompletableFuture} machinery adds around
     * stage failures, so the failure can be interpreted for what it is.
     */
    private static Throwable unwrapCompletion(Throwable error) {
        Throwable t = error;
        while ((t instanceof java.util.concurrent.CompletionException || t instanceof java.util.concurrent.ExecutionException)
                && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static List<PartitionOutcome> failuresOf(List<PartitionOutcome> outcomes) {
        return outcomes.stream().filter(PartitionOutcome::failed).toList();
    }

    private static void writeBackAll(List<PartitionOutcome> outcomes) {
        for (PartitionOutcome outcome : outcomes) {
            if (!outcome.failed()) {
                outcome.item().writeBack().accept(outcome.records());
            }
        }
    }

    /**
     * {@return the category label of a failure cause: {@code permanent} or {@code temporary}}
     */
    static String categoryLabel(Throwable cause) {
        return cause instanceof TemporaryTransformException ? "temporary" : "permanent";
    }

    /**
     * {@return the category label of a failure: {@code permanent} or {@code temporary}}
     */
    static String categoryOf(PartitionOutcome outcome) {
        Throwable error = outcome.error();
        if (error instanceof FoldFailureException fold) {
            return categoryLabel(fold.failure().cause());
        }
        return "permanent";
    }

    private static ErrorPolicy terminalPolicyOf(PartitionOutcome outcome, ErrorPolicy defaultPolicy) {
        Throwable error = outcome.error();
        if (error instanceof FoldFailureException fold) {
            List<ConfiguredStep> pipeline = pipelineOf(outcome.item());
            return RecordFold.policyOf(pipeline, fold.failure(), defaultPolicy);
        }
        // a failure unattributable to a step (a plugin bug, an engine failure) always fails the message
        return ErrorPolicy.fail();
    }

    private static boolean failsWholeMessage(PartitionOutcome outcome, ErrorPolicy defaultPolicy) {
        return terminalPolicyOf(outcome, defaultPolicy).policy() == ErrorPolicy.Policy.FAIL;
    }

    private static short errorCodeFor(PartitionOutcome outcome) {
        Throwable error = outcome.error();
        Throwable cause = error instanceof FoldFailureException fold ? fold.failure().cause() : error;
        return cause instanceof TemporaryTransformException
                ? Errors.UNKNOWN_SERVER_ERROR.code()
                : Errors.INVALID_RECORD.code();
    }

    /**
     * {@return the blocks of the work item's pipeline: one block per matching manipulation, in configured order}
     * The same order {@link #pipelineOf} flattens, so both views of the pipeline agree by construction.
     */
    private static List<RecordFold.Block> blocksOf(PartitionWorkItem workItem) {
        return workItem.manipulations().stream()
                .map(manipulation -> new RecordFold.Block(manipulation.steps()))
                .toList();
    }

    private static List<ConfiguredStep> pipelineOf(PartitionWorkItem workItem) {
        // must stay in the same order as blocksOf: block i's steps are a contiguous run of the flattened pipeline
        return blocksOf(workItem).stream()
                .flatMap(block -> block.steps().stream())
                .toList();
    }

    private List<CompiledManipulation> matchingManipulations(Direction direction, String topicName, Identity subject) {
        List<CompiledManipulation> matching = new ArrayList<>();
        for (var manipulation : init.compiledManipulations()) {
            if (manipulation.direction() != direction) {
                continue;
            }
            if (!manipulation.topicMatcher().test(topicName)) {
                continue;
            }
            if (!manipulation.subjectGuard().test(subject)) {
                continue;
            }
            matching.add(manipulation);
        }
        return matching;
    }

    /**
     * Composes the batch edits of the matching manipulations: last writer wins per axis (compression, timestamp
     * shift), consistent with scalar edit composition elsewhere.
     */
    private static BatchTransform batchTransformFor(List<CompiledManipulation> manipulations) {
        CompressionType compression = null;
        Duration shift = null;
        for (var manipulation : manipulations) {
            if (manipulation.compressionType() != null) {
                compression = manipulation.compressionType();
            }
            if (manipulation.shiftTimestampBy() != null) {
                shift = manipulation.shiftTimestampBy();
            }
        }
        BatchEdit.Builder builder = BatchEdit.builder();
        if (compression != null) {
            builder.compression(compression);
        }
        if (shift != null) {
            builder.shiftTimestamps(shift.toMillis());
        }
        BatchEdit batchEdit = builder.build();
        return batchEdit.isKeep() ? BatchTransform.keep() : batch -> batchEdit;
    }

    /**
     * The record axis: the ordered blocks of the matching manipulation set — one block per manipulation, its steps
     * in configured order — flattened into one pipeline, run inside one engine editor per record (one engine
     * window slot per record, sequential steps per record).
     */
    private RecordEditor recordTransformFor(PartitionWorkItem workItem,
                                            Direction direction,
                                            Executor executor,
                                            Counter recordsMeter,
                                            String clusterName) {
        List<RecordFold.Block> blocks = blocksOf(workItem);
        ErrorPolicy defaultPolicy = init.defaultErrorPolicy();
        String topicName = workItem.topicName();
        int partitionIndex = workItem.partitionIndex();
        RecordFold.FailureReporter reporter = (failure, absorption) -> {
            String category = categoryLabel(failure.cause());
            ManipulationMetrics.absorbedCounter(clusterName, direction.name(), absorption.absorber(), category).increment();
            switch (absorption) { // exhaustive over the sealed Absorption hierarchy
                case RecordFold.Absorption.ByPolicy byPolicy -> {
                    // the terminal policy absorbed it: also counted in manipulation.errors, as before
                    ManipulationMetrics.errorsCounter(clusterName, direction.name(), byPolicy.policy().policy().wire(), category).increment();
                    LOGGER.atWarn()
                            .addKeyValue("topic", topicName)
                            .addKeyValue("partition", partitionIndex)
                            .addKeyValue("direction", direction.name())
                            .addKeyValue("policy", byPolicy.policy().policy().wire())
                            .addKeyValue("category", category)
                            .addKeyValue("stepIndex", failure.stepIndex())
                            .addKeyValue("plugin", failure.pluginName())
                            .setCause(failure.cause())
                            .log("Manipulation failed; its configured onError policy was applied to the record");
                }
                case RecordFold.Absorption.ByStep byStep -> LOGGER.atWarn()
                        .addKeyValue("topic", topicName)
                        .addKeyValue("partition", partitionIndex)
                        .addKeyValue("direction", direction.name())
                        .addKeyValue("category", category)
                        .addKeyValue("stepIndex", failure.stepIndex())
                        .addKeyValue("plugin", failure.pluginName())
                        .addKeyValue("absorber", byStep.plugin())
                        .addKeyValue("absorberStepIndex", byStep.pipelineIndex())
                        .setCause(failure.cause())
                        .log("Failure absorbed by a configured step; the pipeline continued with the substitution applied");
            }
        };
        return RecordFold.create(blocks, direction, executor, recordsMeter, defaultPolicy, reporter,
                topicName, partitionIndex, workItem.subject());
    }

    private static @Nullable String mappedName(@Nullable String name,
                                               @Nullable Uuid topicId,
                                               TopicNameMapping topicNameMapping) {
        if (!isNameAbsent(name)) {
            return name;
        }
        return topicId == null ? null : topicNameMapping.topicNames().get(topicId);
    }

    private CompletionStage<TopicNameMapping> topicNames(FilterContext context, List<Uuid> idsToResolve) {
        return idsToResolve.isEmpty()
                ? CompletableFuture.completedStage(TopicNameMapping.EMPTY)
                : context.topicNames(idsToResolve);
    }

    @Nullable
    private static String resolveTopicName(@Nullable String name,
                                           @Nullable Uuid topicId,
                                           TopicNameMapping topicNameMapping,
                                           Direction direction,
                                           String clusterName) {
        String resolved = mappedName(name, topicId, topicNameMapping);
        if (resolved == null && idsToResolveNeeded(name, topicId)) {
            // Unresolvable: match no manipulation. Never touch the record; count it and move on.
            ManipulationMetrics.nameMappingFailuresCounter(clusterName, direction.name()).increment();
            LOGGER.atWarn()
                    .addKeyValue("topicId", topicId)
                    .addKeyValue("direction", direction.name())
                    .log("Could not resolve topic name for topic id; the topic will be left untouched");
        }
        return resolved;
    }

    private static boolean idsToResolveNeeded(@Nullable String name, @Nullable Uuid topicId) {
        // only report when there was something to resolve (a name-less topic with a real id)
        return isNameAbsent(name) && isResolvableId(topicId);
    }

    private static boolean isNameAbsent(@Nullable String name) {
        return name == null || name.isEmpty();
    }

    private static boolean isResolvableId(@Nullable Uuid topicId) {
        // ZERO_UUID means "no topic id set" (older protocol versions); there is nothing to resolve
        return topicId != null && !Uuid.ZERO_UUID.equals(topicId);
    }

    /**
     * Resolves the client subject once per message, converting the proxy's (deprecated) subject to the stable
     * {@link Subject} the plugin SPI exposes. The conversion is written against the {@link Identity} bridge, so
     * it survives the proxy returning either concrete Subject type unchanged.
     */
    @SuppressWarnings("removal") // FilterContext#authenticatedSubject returns the deprecated Subject; it implements Identity
    private static Subject authenticatedSubject(FilterContext context) {
        return asSubject(context.authenticatedSubject());
    }

    private static Subject asSubject(Identity identity) {
        // every Identity is a Subject already or carries the same principals; either way the record is a lossless,
        // defensive re-wrap (the set is referenced, not copied)
        return identity instanceof Subject subject ? subject : new Subject(identity.principals());
    }

    private static String topicNames(ProduceRequestData request, TopicNameMapping topicNameMapping) {
        return request.topicData().stream().map(td -> topicNameOrId(td.name(), td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNames(FetchResponseData response, TopicNameMapping topicNameMapping) {
        return response.responses().stream().map(td -> topicNameOrId(td.topic(), td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNames(ShareFetchResponseData response, TopicNameMapping topicNameMapping) {
        return response.responses().stream().map(td -> topicNameOrId(null, td.topicId(), topicNameMapping)).collect(Collectors.joining(","));
    }

    private static String topicNameOrId(@Nullable String name, @Nullable Uuid topicId, TopicNameMapping topicNameMapping) {
        String resolved = mappedName(name, topicId, topicNameMapping);
        return resolved != null ? resolved : String.valueOf(topicId);
    }
}
