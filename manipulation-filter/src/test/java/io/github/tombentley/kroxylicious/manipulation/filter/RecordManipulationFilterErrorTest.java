/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.StreamSupport;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.ShareFetchResponseData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.Records;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.testing.filter.assertj.MockFilterContextAssert;
import io.kroxylicious.testing.filter.context.MockFilterContext;
import io.kroxylicious.testing.filter.record.RecordTestUtils;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.filter.config.Direction;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The error model, end to end: each {@code onError} policy against each direction, the KIP-467 short-circuit of
 * produce requests, fetch/share-fetch partition rewrites, absorber precedence through the configured pipeline,
 * and the error metrics. Steps are synthetic inline transforms; startup wiring of plugins is covered by
 * {@code RecordManipulationTest}.
 *
 * <p>Note: the same-thread executor runs the transform pipeline inline, and matched records are rewritten in
 * place, so every "expected original" value in these tests is captured <em>before</em> the filter is invoked.</p>
 */
class RecordManipulationFilterErrorTest {

    private static final Header[] NO_HEADERS = new Header[0];
    private static final Executor INLINE = Runnable::run;
    private static final Direction INTO_CLUSTER = Direction.INTO_CLUSTER;
    private static final Direction OUT_OF_CLUSTER = Direction.OUT_OF_CLUSTER;
    private static final String TOPIC = "orders";
    private static final String OTHER_TOPIC = "payments";

    private static final ErrorPolicy FAIL = new ErrorPolicy(ErrorPolicy.Policy.FAIL);
    private static final ErrorPolicy DROP = new ErrorPolicy(ErrorPolicy.Policy.DROP);
    private static final ErrorPolicy RESPOND = new ErrorPolicy(ErrorPolicy.Policy.RESPOND);
    private static final ErrorPolicy PASSTHROUGH = new ErrorPolicy(ErrorPolicy.Policy.PASSTHROUGH);

    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void addMeterRegistry() {
        meterRegistry = new SimpleMeterRegistry();
        Metrics.globalRegistry.add(meterRegistry);
    }

    @AfterEach
    void removeMeterRegistry() {
        Metrics.globalRegistry.remove(meterRegistry);
    }

    // --- produce × policy ---

    @Test
    void produceFailPolicyFailsTheRequestAndNothingIsForwarded() {
        var filter = filterWith(failingOnValue("bad", false), FAIL);
        var request = produceRequest(TOPIC, "good", "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).failsWithin(Duration.ZERO);
        assertThat(errorsMetric("INTO_CLUSTER", "fail", "permanent")).isEqualTo(1.0);
    }

    @Test
    void produceRespondPolicyShortCircuitsTheRequestWithKip467Error() {
        var filter = filterWith(failingOnValue("bad", false), RESPOND);
        var request = produceRequest(TOPIC, "good", "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partition = topic(response, TOPIC).partitionResponses().getFirst();
                    assertThat(partition.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                }));
        assertThat(errorsMetric("INTO_CLUSTER", "respond", "permanent")).isEqualTo(1.0);
    }

    @Test
    void producePassthroughPolicyForwardsTheRecordUntouched() {
        var filter = filterWith(failingOnValue("bad", false), PASSTHROUGH);
        var request = produceRequest(TOPIC, "good", "bad");
        var before = produceRecordsBytes(request);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(produceRecordsBytes(forwarded)).isEqualTo(before)));
        assertThat(errorsMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    // --- KIP-467 produce short-circuit details ---

    @Test
    void kip467ResponseNamesTheOffendingRecordForMultiBatchPartitions() {
        var filter = filterWith(failingOnValue("bad", false), RESPOND);
        // the offending record is the second record of the third batch: its KIP-467 batch index is its position
        // within its batch (1) — not the batch ordinal (2) and not its index across the partition's records (5)
        MemoryRecords input = concat(concat(
                keyedBatchAt(0L, "good0", "good1"),
                keyedBatchAt(2L, "good2", "good3")),
                keyedBatchAt(4L, "good4", "bad"));
        var request = produceRequestWithRecords(TOPIC, input);
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var t = topic(response, TOPIC);
                    assertThat(t.name()).isEqualTo(TOPIC);
                    var partition = t.partitionResponses().get(0);
                    assertThat(partition.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(partition.recordErrors()).hasSize(1);
                    assertThat(partition.recordErrors().getFirst().batchIndex()).isEqualTo(1);
                    assertThat(partition.recordErrors().getFirst().batchIndexErrorMessage()).contains("failer");
                    assertThat(partition.errorMessage()).isNotNull();
                }));
    }

    @Test
    void kip467TemporaryFailureGetsUnknownServerErrorAndNoRecordErrors() {
        var filter = filterWith(failingOnValue("bad", true), RESPOND);
        var request = produceRequest(TOPIC, "good", "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partition = topic(response, TOPIC).partitionResponses().getFirst();
                    assertThat(partition.errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                    assertThat(partition.recordErrors()).isEmpty();
                }));
        assertThat(errorsMetric("INTO_CLUSTER", "respond", "temporary")).isEqualTo(1.0);
    }

    @Test
    void kip467RequestWithMixedPermanentAndTemporaryFailuresCodesEachGuiltyPartition() {
        // two manipulations match; one step fails permanently on "bad-permanent", another step fails with a
        // temporary failure on "bad-dependency"; different partitions fail in different manipulations
        CompiledManipulation permanentBranch = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                RESPOND, List.of(new ConfiguredStep("permanent-branch", failingOnValue("bad-permanent", false), RESPOND)));
        CompiledManipulation temporaryBranch = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                RESPOND, List.of(new ConfiguredStep("temporary-branch", failingOnValue("bad-dependency", true), RESPOND)));
        var filter = new RecordManipulationFilter(new Init(List.of(permanentBranch, temporaryBranch), java.util.Map.of(), 50), INLINE);
        var request = produceRequestTwoPartitions(TOPIC, List.of("bad-permanent"), List.of("bad-dependency"));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partitions = topic(response, TOPIC).partitionResponses();
                    assertThat(partitions).hasSize(2);
                    assertThat(partitions.get(0).errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(partitions.get(0).recordErrors()).hasSize(1);
                    assertThat(partitions.get(1).errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                    assertThat(partitions.get(1).recordErrors()).isEmpty();
                }));
    }

    @Test
    void kip467RequestWithOnlyTemporaryFailuresCodesEveryPartitionAsRetriable() {
        CompiledManipulation failing = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("temporary-branch", failingOnValue("bad", true), RESPOND)));
        var filter = new RecordManipulationFilter(new Init(List.of(failing), java.util.Map.of(), 50), INLINE);
        // one guilty partition, one innocent partition
        var request = produceRequestTwoPartitions(TOPIC, List.of("bad"), List.of("good"));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var partitions = topic(response, TOPIC).partitionResponses();
                    assertThat(partitions.get(0).errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                    assertThat(partitions.get(1).errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                    assertThat(partitions.get(1).recordErrors()).isEmpty();
                }));
    }

    @Test
    void kip467RequestAnswersAllTopicsAndOnlyTheGuiltyPartitionsCarryRecordErrors() {
        var filter = filterWith(failingOnValue("bad", false), RESPOND);
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(TOPIC)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records("bad")))));
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(OTHER_TOPIC) // no manipulation matches this topic
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records("untouched")))));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    assertThat(response.responses()).hasSize(2);
                    var guilty = topic(response, TOPIC).partitionResponses().getFirst();
                    assertThat(guilty.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(guilty.recordErrors()).hasSize(1);
                    var bystander = topic(response, OTHER_TOPIC).partitionResponses().getFirst();
                    assertThat(bystander.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    assertThat(bystander.recordErrors()).isEmpty();
                    assertThat(bystander.errorMessage()).isNotNull();
                }));
    }

    @Test
    void kip467ResponsePreservesTopicIdentificationForTopicIdRequests() {
        var topicId = new Uuid(7L, 7L);
        var filter = filterWith(failingOnValue("bad", false), RESPOND);
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setTopicId(topicId)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records("bad")))));
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).withTopicName(topicId, TOPIC).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse()
                .hasMessageInstanceOfSatisfying(ProduceResponseData.class, response -> {
                    var t = topics(response).getFirst();
                    // the response mirrors the request's topic identification mechanism: a topic-id request gets the id back
                    assertThat(t.topicId()).isEqualTo(topicId);
                }));
    }

    // --- fetch × policy ---

    @Test
    void fetchFailPolicyFailsTheResponseAndNothingIsForwarded() {
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), FAIL);
        var response = fetchResponse(TOPIC, "good", "bad");
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).failsWithin(Duration.ZERO);
        assertThat(errorsMetric("OUT_OF_CLUSTER", "fail", "permanent")).isEqualTo(1.0);
    }

    @Test
    void fetchRespondPolicyRewritesTheFailedPartitionAndSiblingsDeliver() {
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), RESPOND);
        var response = new FetchResponseData();
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic(TOPIC)
                .setPartitions(List.of(
                        new FetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records("bad")),
                        new FetchResponseData.PartitionData().setPartitionIndex(1).setRecords(records("good")))));
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic(OTHER_TOPIC) // no manipulation matches; must pass through untouched
                .setPartitions(List.of(new FetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records("untouched")))));
        long sibling = recordTimestamps(response.responses().get(0).partitions().get(1).records()).get(0);
        long bystander = recordTimestamps(response.responses().get(1).partitions().get(0).records()).get(0);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class, forwarded -> {
                    var failed = forwarded.responses().get(0).partitions().get(0);
                    assertThat(failed.records()).isNull();
                    assertThat(failed.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    var good = forwarded.responses().get(0).partitions().get(1);
                    assertThat(good.records()).isNotNull();
                    assertThat(good.errorCode()).isZero();
                    assertThat(recordTimestamps(good.records())).containsExactly(sibling);
                    var other = forwarded.responses().get(1).partitions().get(0);
                    assertThat(other.records()).isNotNull();
                    assertThat(other.errorCode()).isZero();
                    assertThat(recordTimestamps(other.records())).containsExactly(bystander);
                }));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "respond", "permanent")).isEqualTo(1.0);
    }

    @Test
    void fetchRespondTemporaryFailureUsesUnknownServerError() {
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", true), RESPOND);
        var response = fetchResponse(TOPIC, "bad");
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class, forwarded -> {
                    var partition = forwarded.responses().get(0).partitions().get(0);
                    assertThat(partition.records()).isNull();
                    assertThat(partition.errorCode()).isEqualTo(Errors.UNKNOWN_SERVER_ERROR.code());
                }));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "respond", "temporary")).isEqualTo(1.0);
    }

    @Test
    void fetchPassthroughPolicyForwardsTheRecordUntouched() {
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), PASSTHROUGH);
        var response = fetchResponse(TOPIC, "good", "bad");
        var before = recordValuesOfFetch(response);
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class,
                        forwarded -> assertThat(recordValuesOfFetch(forwarded)).isEqualTo(before)));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    @Test
    void fetchDropPolicyExcisesOnlyTheFailedRecord() {
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), DROP);
        var response = fetchResponse(TOPIC, "good", "bad", "also-good");
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(FetchResponseData.class,
                        forwarded -> assertThat(recordValuesOfFetch(forwarded)).containsExactly("good", "also-good")));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "drop", "permanent")).isEqualTo(1.0);
    }

    // --- share-fetch × policy ---

    @Test
    void shareFetchRespondPolicyRewritesTheFailedPartitionAndSiblingsDeliver() {
        var topicId = new Uuid(7L, 7L);
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), RESPOND);
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(
                        new ShareFetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records("bad")),
                        new ShareFetchResponseData.PartitionData().setPartitionIndex(1).setRecords(records("good")))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(topicId, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class, forwarded -> {
                    var failed = forwarded.responses().valuesList().get(0).partitions().get(0);
                    assertThat(failed.records()).isNull();
                    assertThat(failed.errorCode()).isEqualTo(Errors.INVALID_RECORD.code());
                    var good = forwarded.responses().valuesList().get(0).partitions().get(1);
                    assertThat(good.records()).isNotNull();
                    assertThat(good.errorCode()).isZero();
                }));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "respond", "permanent")).isEqualTo(1.0);
    }

    @Test
    void shareFetchFailPolicyFailsTheResponseAndNothingIsForwarded() {
        var topicId = new Uuid(7L, 7L);
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), FAIL);
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records("bad")))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(topicId, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).failsWithin(Duration.ZERO);
        assertThat(errorsMetric("OUT_OF_CLUSTER", "fail", "permanent")).isEqualTo(1.0);
    }

    @Test
    void shareFetchPassthroughPolicyForwardsTheRecordUntouched() {
        var topicId = new Uuid(7L, 7L);
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), PASSTHROUGH);
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records("bad")))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(topicId, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class,
                        forwarded -> assertThat(recordValuesOf(forwarded.responses().valuesList().get(0).partitions().getFirst().records()))
                                .containsExactly("bad")));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    @Test
    void shareFetchDropPolicyExcisesTheFailedRecord() {
        var topicId = new Uuid(7L, 7L);
        var filter = filterWith(OUT_OF_CLUSTER, failingOnValue("bad", false), DROP);
        var response = new ShareFetchResponseData();
        response.responses().add(new ShareFetchResponseData.ShareFetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new ShareFetchResponseData.PartitionData().setPartitionIndex(0)
                        .setRecords(records("good", "bad")))));
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).withTopicName(topicId, TOPIC).build();

        var stage = filter.onShareFetchResponse(ShareFetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardResponse()
                .hasMessageInstanceOfSatisfying(ShareFetchResponseData.class,
                        forwarded -> assertThat(recordValuesOf(forwarded.responses().valuesList().get(0).partitions().getFirst().records()))
                                .containsExactly("good")));
        assertThat(errorsMetric("OUT_OF_CLUSTER", "drop", "permanent")).isEqualTo(1.0);
    }

    // --- manipulation-as-block: one block per manipulation, failure scoped to its block ---

    @Test
    void aFailingManipulationWithPassthroughAppliesNothingAndTheNextManipulationAppliesOnTheRawRecord() {
        // the #25 fix: A fails; B's edits land on the raw record, not on top of A's discarded ones
        AtomicReference<String> seen = new AtomicReference<>();
        CompiledManipulation failing = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                PASSTHROUGH,
                List.of(new ConfiguredStep("editor", constantValueStep("A"), PASSTHROUGH),
                        new ConfiguredStep("failer", failingOnValue("A", false), PASSTHROUGH)));
        CompiledManipulation observer = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("observer", observingValueStep(seen), FAIL)));
        var filter = new RecordManipulationFilter(new Init(List.of(failing, observer), java.util.Map.of(), 50), INLINE);
        var request = produceRequest(TOPIC, "raw");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(seen.get()).isEqualTo("raw");
        assertThat(absorbedMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
        assertThat(errorsMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
        // the failing manipulation contributed nothing, so B saw the raw record and the request was forwarded
        assertThat(errorsMetric("INTO_CLUSTER", "fail", "permanent")).isEqualTo(0.0);
    }

    @Test
    void fetchMultiManipulationEarlierBlockEditsSurviveALaterBlocksPassthrough() {
        AtomicReference<String> seen = new AtomicReference<>();
        CompiledManipulation editor = new CompiledManipulation(OUT_OF_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("editor", constantValueStep("masked"), FAIL)));
        CompiledManipulation failing = new CompiledManipulation(OUT_OF_CLUSTER, s -> true, TOPIC::equals, null, null,
                PASSTHROUGH, List.of(new ConfiguredStep("failer", failingOnValue("masked", false), PASSTHROUGH)));
        CompiledManipulation observer = new CompiledManipulation(OUT_OF_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("observer", observingValueStep(seen), FAIL)));
        var filter = new RecordManipulationFilter(new Init(List.of(editor, failing, observer), java.util.Map.of(), 50), INLINE);
        var response = fetchResponse(TOPIC, "masked");
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        // the failing block fell back to its checkpoint (the editor's edit); B saw "masked", not the raw record
        assertThat(seen.get()).isEqualTo("masked");
        assertThat(absorbedMetric("OUT_OF_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    @Test
    void aPassthroughManipulationOnTheFetchPathAppliesNothingAndSiblingManipulationsApply() {
        CompiledManipulation failing = new CompiledManipulation(OUT_OF_CLUSTER, s -> true, TOPIC::equals, null, null,
                PASSTHROUGH, List.of(new ConfiguredStep("failer", failingOnValue("bad", false), PASSTHROUGH)));
        CompiledManipulation masker = new CompiledManipulation(OUT_OF_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("masker", constantValueStep("masked"), FAIL)));
        var filter = new RecordManipulationFilter(new Init(List.of(failing, masker), java.util.Map.of(), 50), INLINE);
        var response = fetchResponse(TOPIC, "good", "bad");
        var header = new ResponseHeaderData();
        var context = MockFilterContext.builder(header, response).build();

        var stage = filter.onFetchResponse(FetchResponseData.HIGHEST_SUPPORTED_VERSION, header, response, context);

        assertThat(stage).succeedsWithin(Duration.ZERO)
                .satisfies(result -> MockFilterContextAssert.assertThat(result)
                        .isForwardResponse()
                        .hasMessageInstanceOfSatisfying(FetchResponseData.class,
                                forwarded -> assertThat(recordValuesOfFetch(forwarded)).containsExactly("masked", "masked")));
        assertThat(absorbedMetric("OUT_OF_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    @Test
    void aRespondManipulationShortCircuitsTheProduceRequestEvenWhenALaterManipulationWouldSucceed() {
        CompiledManipulation failing = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                RESPOND, List.of(new ConfiguredStep("failer", failingOnValue("bad", false), RESPOND)));
        CompiledManipulation bystander = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                FAIL, List.of(new ConfiguredStep("bystander", constantValueStep("never reached"), FAIL)));
        var filter = new RecordManipulationFilter(new Init(List.of(failing, bystander), java.util.Map.of(), 50), INLINE);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO)
                .satisfies(result -> MockFilterContextAssert.assertThat(result).isShortCircuitResponse());
        assertThat(errorsMetric("INTO_CLUSTER", "respond", "permanent")).isEqualTo(1.0);
    }

    @Test
    void twoManipulationsFailingPassthroughAreEachAbsorbedAndCounted() {
        // a record may absorb once per failed manipulation (block), not once overall
        CompiledManipulation first = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                PASSTHROUGH, List.of(new ConfiguredStep("failer-one", failingOnValue("bad", false), PASSTHROUGH)));
        CompiledManipulation second = new CompiledManipulation(INTO_CLUSTER, s -> true, TOPIC::equals, null, null,
                PASSTHROUGH, List.of(new ConfiguredStep("failer-two", failingOnValue("bad", false), PASSTHROUGH)));
        var filter = new RecordManipulationFilter(new Init(List.of(first, second), java.util.Map.of(), 50), INLINE);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(absorbedMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(2.0);
        assertThat(errorsMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(2.0);
    }

    // --- absorber precedence through the configured pipeline ---

    @Test
    void downstreamStepSeesTheAbsorbedSubstituteNotTheFailure() {
        String id = "absorber-downstream-test";
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
        var recordingConfigure = new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin()
                .configure(new io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.Config(id), null);
        var absorber = absorber(RecordEdit.builder().clearValue().build());
        var filter = filterWith(INTO_CLUSTER,
                List.of(new ConfiguredStep("failer", failingOnValue("bad", false), FAIL),
                        new ConfiguredStep("absorber", absorber, FAIL),
                        new ConfiguredStep("recording", recordingConfigure, FAIL)),
                FAIL);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        var invocations = io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.state(id).invocations();
        assertThat(invocations).hasSize(1);
        assertThat(invocations.getFirst().resolvedValueSize()).isEqualTo(-1); // the value was cleared by the absorber
        io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin.clear(id);
    }

    @Test
    void aFailureAbsorbedByAStepIsCountedWithTheAbsorbersName() {
        var absorber = absorber(RecordEdit.builder().clearValue().build());
        var filter = filterWith(INTO_CLUSTER,
                List.of(new ConfiguredStep("failer", failingOnValue("bad", false), FAIL),
                        new ConfiguredStep("absorber", absorber, FAIL)),
                FAIL);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO);
        assertThat(absorbedMetric("INTO_CLUSTER", "absorber", "permanent")).isEqualTo(1.0);
        // not a terminal-policy absorption: manipulation.errors{policy=passthrough} stays at zero
        assertThat(errorsMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(0.0);
    }

    @Test
    void firstAbsorberWins() {
        var clearValue = absorber(RecordEdit.builder().clearValue().build());
        var clearKey = absorber(RecordEdit.builder().clearKey().build());
        var filter = filterWith(INTO_CLUSTER,
                List.of(new ConfiguredStep("failer", failingOnValue("bad", false), FAIL),
                        new ConfiguredStep("clear-value", clearValue, FAIL),
                        new ConfiguredStep("clear-key", clearKey, FAIL)),
                FAIL);
        var request = produceRequestWithKeys(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        // the first absorber cleared the value; the second saw an edit (not a failure) and did nothing
        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class, forwarded -> {
                    Record record = onlyRecord(forwarded);
                    assertThat(record.value()).isNull();
                    assertThat(record.key()).isNotNull();
                }));
    }

    @Test
    void nonAbsorbedFailureFallsThroughToTheTerminalPolicy() {
        // the absorber refuses temporary failures; the terminal policy applies
        var pickyAbsorber = absorberFor(PermanentTransformException.class, RecordEdit.builder().clearValue().build());
        var filter = filterWith(INTO_CLUSTER,
                List.of(new ConfiguredStep("failer", failingOnValue("bad", true), RESPOND),
                        new ConfiguredStep("picky", pickyAbsorber, FAIL)),
                FAIL);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isShortCircuitResponse());
        assertThat(errorsMetric("INTO_CLUSTER", "respond", "temporary")).isEqualTo(1.0);
    }

    @Test
    void passthroughTerminalPolicyEmitsTheRecordUntouchedEvenWithPriorSteps() {
        // an earlier step made an edit; the terminal passthrough still emits the raw record.
        // the failing step only ever sees the accumulated bytes, so it fires on the edited value
        var editor = new ConfiguredStep("editor", new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return CompletableFuture.completedFuture(
                        new StepEdit(RecordEdit.value(ByteBuffer.wrap("edited".getBytes(UTF_8)))));
            }
        }, FAIL);
        var failer = new ConfiguredStep("failer", failingOnValue("edited", false), PASSTHROUGH);
        var filter = filterWith(INTO_CLUSTER, List.of(editor, failer), FAIL);
        var request = produceRequest(TOPIC, "bad");
        var header = new RequestHeaderData();
        var context = MockFilterContext.builder(header, request).build();

        var stage = filter.onProduceRequest(ProduceRequestData.HIGHEST_SUPPORTED_VERSION, header, request, context);

        assertThat(stage).succeedsWithin(Duration.ZERO).satisfies(result -> MockFilterContextAssert.assertThat(result)
                .isForwardRequest()
                .hasMessageInstanceOfSatisfying(ProduceRequestData.class,
                        forwarded -> assertThat(recordValuesOf(forwarded)).containsExactly("bad")));
        assertThat(errorsMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
        assertThat(absorbedMetric("INTO_CLUSTER", "passthrough", "permanent")).isEqualTo(1.0);
    }

    private static List<ProduceResponseData.TopicProduceResponse> topics(ProduceResponseData response) {
        List<ProduceResponseData.TopicProduceResponse> out = new ArrayList<>();
        response.responses().forEach(out::add);
        return out;
    }

    private static ProduceResponseData.TopicProduceResponse topic(ProduceResponseData response, String name) {
        return topics(response).stream()
                .filter(t -> name == null ? t.name() == null : name.equals(t.name()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no topic " + name + " in response"));
    }

    // --- helpers ---

    private static RecordManipulationFilter filterWith(RecordTransform transform, ErrorPolicy policy) {
        return filterWith(INTO_CLUSTER, List.of(new ConfiguredStep("failer", transform, policy)), policy);
    }

    private static RecordManipulationFilter filterWith(Direction direction, RecordTransform transform, ErrorPolicy policy) {
        return filterWith(direction, List.of(new ConfiguredStep("failer", transform, policy)), policy);
    }

    private static RecordManipulationFilter filterWith(Direction direction, List<ConfiguredStep> steps, ErrorPolicy manipulationPolicy) {
        var manipulation = new CompiledManipulation(direction, subject -> true, TOPIC::equals, null, null,
                manipulationPolicy, steps);
        return new RecordManipulationFilter(new Init(List.of(manipulation), java.util.Map.of(), 50), INLINE);
    }

    /**
     * A step that sets the record's value to the given constant.
     */
    private static RecordTransform constantValueStep(String value) {
        return input -> CompletableFuture.completedFuture(
                new StepEdit(RecordEdit.value(ByteBuffer.wrap(value.getBytes(UTF_8)))));
    }

    /**
     * A step that keeps the record but records the value it saw, resolved as of this step.
     */
    private static RecordTransform observingValueStep(AtomicReference<String> seen) {
        return input -> {
            seen.set(valueAsString(input.resolved()));
            return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
        };
    }

    /**
     * A step that throws (synchronously) a failure of the given kind when the record's value, as accumulated as of
     * this step (the only view a step has), equals {@code failingValue}; anything else it keeps.
     */
    private static RecordTransform failingOnValue(String failingValue, boolean temporary) {
        return input -> {
            // while a failure is standing this step is not invoked (recover is); the default recover leaves it standing
            String value = valueAsString(input.resolved());
            if (failingValue.equals(value)) {
                throw temporary
                        ? new TemporaryTransformException("dependency unavailable")
                        : new PermanentTransformException("record rejected by test step");
            }
            return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
        };
    }

    /**
     * A step that absorbs any failure with the given substitute. Incoming edits are kept.
     */
    private static RecordTransform absorber(RecordEdit substitute) {
        return absorberFor(null, substitute);
    }

    /**
     * A step that absorbs failures of {@code onlyCase} (or every failure when null) with the given
     * substitute, as a {@code recover}-override absorber. Incoming edits are kept; while a failure is
     * standing, the failure's kind decides whether it is absorbed or left standing.
     */
    private static RecordTransform absorberFor(Class<? extends TransformException> onlyCase, RecordEdit substitute) {
        return new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StepInput input) {
                return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
            }

            @Override
            public CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                if (onlyCase != null && !onlyCase.isInstance(failure.cause())) {
                    // not a failure this absorber handles: the failure stands, origin attribution unchanged
                    return CompletableFuture.failedStage(failure.cause());
                }
                return CompletableFuture.completedFuture(new StepEdit(substitute));
            }
        };
    }

    private static String valueAsString(ResolvedRecord record) {
        ByteBuffer value = record.value();
        if (value == null) {
            return null;
        }
        byte[] bytes = new byte[value.remaining()];
        value.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static MemoryRecords records(String... values) {
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(RecordTestUtils.record(i, RecordTestUtils.DEFAULT_TIMESTAMP, null, values[i].getBytes(UTF_8), NO_HEADERS));
        }
        return RecordTestUtils.memoryRecords(records);
    }

    private static MemoryRecords keyedRecords(String... values) {
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(RecordTestUtils.record(i, RecordTestUtils.DEFAULT_TIMESTAMP,
                    ("k" + i).getBytes(UTF_8), values[i].getBytes(UTF_8), NO_HEADERS));
        }
        return RecordTestUtils.memoryRecords(records);
    }

    private static ProduceRequestData produceRequestWithKeys(String topicName, String... values) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(0)
                        .setRecords(keyedRecords(values)))));
        return request;
    }

    private static MemoryRecords keyedBatchAt(long baseOffset, String... values) {
        List<SimpleRecord> records = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            records.add(new SimpleRecord(100L, ("k" + (baseOffset + i)).getBytes(UTF_8), values[i].getBytes(UTF_8)));
        }
        return MemoryRecords.withRecords(baseOffset, Compression.NONE, records.toArray(new SimpleRecord[0]));
    }

    private static MemoryRecords concat(MemoryRecords first, MemoryRecords second) {
        ByteBuffer a = first.buffer().duplicate();
        ByteBuffer b = second.buffer().duplicate();
        ByteBuffer out = ByteBuffer.allocate(a.remaining() + b.remaining());
        out.put(a);
        out.put(b);
        out.flip();
        return MemoryRecords.readableRecords(out);
    }

    private static Record onlyRecord(ProduceRequestData request) {
        return onlyRecord(request.topicData().iterator().next().partitionData().getFirst().records());
    }

    private static Record onlyRecord(BaseRecords records) {
        return StreamSupport.stream(((Records) records).records().spliterator(), false).findFirst().orElseThrow();
    }

    private static ProduceRequestData produceRequest(String topicName, String... values) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(0)
                        .setRecords(records(values)))));
        return request;
    }

    private static ProduceRequestData produceRequestWithRecords(String topicName, MemoryRecords memoryRecords) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(memoryRecords))));
        return request;
    }

    private static ProduceRequestData produceRequestTwoPartitions(String topicName, List<String> partition0, List<String> partition1) {
        var request = new ProduceRequestData();
        request.topicData().add(new ProduceRequestData.TopicProduceData()
                .setName(topicName)
                .setPartitionData(List.of(
                        new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records(partition0.toArray(new String[0]))),
                        new ProduceRequestData.PartitionProduceData().setIndex(1).setRecords(records(partition1.toArray(new String[0]))))));
        return request;
    }

    private static FetchResponseData fetchResponse(String topicName, String... values) {
        var response = new FetchResponseData();
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic(topicName)
                .setPartitions(List.of(new FetchResponseData.PartitionData().setPartitionIndex(0).setRecords(records(values)))));
        return response;
    }

    private static byte[] produceRecordsBytes(ProduceRequestData request) {
        return recordsBytes(request.topicData().stream()
                .flatMap(t -> t.partitionData().stream())
                .map(ProduceRequestData.PartitionProduceData::records)
                .filter(java.util.Objects::nonNull)
                .map(MemoryRecords.class::cast)
                .toList());
    }

    private static byte[] recordsBytes(List<MemoryRecords> memoryRecords) {
        int total = memoryRecords.stream().mapToInt(m -> m.buffer().remaining()).sum();
        ByteBuffer out = ByteBuffer.allocate(total);
        for (var m : memoryRecords) {
            out.put(m.buffer().duplicate());
        }
        return out.array();
    }

    private static List<String> recordValuesOfFetch(FetchResponseData response) {
        return recordValuesOf(response.responses().get(0).partitions().get(0).records());
    }

    private static List<String> recordValuesOf(BaseRecords records) {
        List<String> values = new ArrayList<>();
        StreamSupport.stream(((Records) records).records().spliterator(), false)
                .forEach(record -> {
                    ByteBuffer value = record.value();
                    byte[] bytes = new byte[value == null ? 0 : value.remaining()];
                    if (value != null) {
                        value.get(bytes);
                    }
                    values.add(new String(bytes, StandardCharsets.UTF_8));
                });
        return values;
    }

    private static List<String> recordValuesOf(ProduceRequestData request) {
        return recordValuesOf(request.topicData().iterator().next().partitionData().getFirst().records());
    }

    private static List<Long> recordTimestamps(BaseRecords records) {
        List<Long> timestamps = new ArrayList<>();
        StreamSupport.stream(((Records) records).records().spliterator(), false)
                .forEach(record -> timestamps.add(record.timestamp()));
        return timestamps;
    }

    private static double errorsMetric(String direction, String policy, String category) {
        var counter = Metrics.globalRegistry.find(ManipulationMetrics.ERRORS)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, direction)
                .tag(ManipulationMetrics.POLICY_LABEL, policy)
                .tag(ManipulationMetrics.CATEGORY_LABEL, category)
                .counter();
        return counter == null ? 0.0 : counter.count();
    }

    private static double absorbedMetric(String direction, String absorber, String category) {
        var counter = Metrics.globalRegistry.find(ManipulationMetrics.ABSORBED)
                .tag(ManipulationMetrics.VIRTUAL_CLUSTER_LABEL, MockFilterContext.DEFAULT_VIRTUAL_CLUSTER_NAME)
                .tag(ManipulationMetrics.DIRECTION_LABEL, direction)
                .tag(ManipulationMetrics.ABSORBER_LABEL, absorber)
                .tag(ManipulationMetrics.CATEGORY_LABEL, category)
                .counter();
        return counter == null ? 0.0 : counter.count();
    }
}
