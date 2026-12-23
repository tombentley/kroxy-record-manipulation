/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import io.github.tombentley.kroxylicious.manipulation.filter.ApplyToConfig.Via;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.testplugins.EchoPayload;
import io.github.tombentley.kroxylicious.manipulation.testplugins.FailingPayload;
import io.github.tombentley.kroxylicious.manipulation.testplugins.RecordingPlugin;
import io.github.tombentley.kroxylicious.manipulation.testplugins.UpperCasePayload;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the ApplyTo bridge: startup resolution of the nested payload-scope step (wrong-layer and
 * unknown plugins are rejected at startup), the presence model for absent and zero-byte record members
 * (they flow through the pipeline as {@code Payload.Null} / {@code Payload.Empty}), the header exact-name
 * target, identity short-circuiting, and failure wrapping with attribution. Plugin resolution is faked; the
 * end-to-end path through the filter is covered by {@code ApplyToBridgeFilterTest}.
 */
class ApplyToTest {

    private static final String TOPIC = "test-topic";
    private static final int PARTITION = 5;
    private static final Subject SUBJECT = Subject.anonymous();

    private static final ApplyToConfig VALUE_UPPERCASE = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
            new Via("UpperCasePayload", new UpperCasePayload.Config()));

    private static RecordInitializationContext l2Context(Map<String, PayloadTransformService<?>> payloadPlugins) {
        return new RecordInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                Object found = payloadPlugins.get(implementationName);
                if (found == null) {
                    throw new UnknownPluginInstanceException("Unknown PayloadTransformService for '" + implementationName + "'");
                }
                return pluginClass.cast(found);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("No services in bridge unit tests");
            }
        };
    }

    private static Map<String, PayloadTransformService<?>> payloadPlugins() {
        Map<String, PayloadTransformService<?>> plugins = new HashMap<>();
        plugins.put("EchoPayload", new EchoPayload());
        plugins.put("UpperCasePayload", new UpperCasePayload());
        plugins.put("FailingPayload", new FailingPayload());
        return plugins;
    }

    private static RecordTransform configure(ApplyToConfig config, Map<String, PayloadTransformService<?>> payloadPlugins) {
        return new ApplyTo().configure(config, l2Context(payloadPlugins));
    }

    private static RecordView record(@Nullable ByteBuffer key,
                                     @Nullable ByteBuffer value,
                                     Header[] wireHeaders) {
        // The tests build wire records with Kroxylicious headers; convert once, at the boundary
        List<HeaderView> headers = new ArrayList<>(wireHeaders.length);
        for (Header wire : wireHeaders) {
            byte[] wireValue = wire.value();
            headers.add(new HeaderView(wire.key(),
                    wireValue == null ? null : ByteBuffer.wrap(wireValue).asReadOnlyBuffer()));
        }
        List<HeaderView> headerViews = List.copyOf(headers);
        return new RecordView() {
            @Override
            public long offset() {
                return 1L;
            }

            @Override
            public long timestamp() {
                return 42L;
            }

            @Override
            public int sequence() {
                return -1;
            }

            @Override
            public boolean hasKey() {
                return key != null;
            }

            @Override
            public ByteBuffer key() {
                return key == null ? null : key.asReadOnlyBuffer();
            }

            @Override
            public boolean hasValue() {
                return value != null;
            }

            @Override
            public ByteBuffer value() {
                return value == null ? null : value.asReadOnlyBuffer();
            }

            @Override
            public List<HeaderView> headers() {
                return headerViews;
            }

            @Override
            public int sizeInBytes() {
                return 1;
            }
        };
    }

    private static ByteBuffer bytes(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String read(ByteBuffer buffer) {
        byte[] out = new byte[buffer.remaining()];
        buffer.get(out);
        return new String(out, StandardCharsets.UTF_8);
    }

    private static StepInputImpl input(RecordView record, RecordEdit accumulated) {
        return new StepInputImpl(null, record, accumulated, TOPIC, PARTITION, SUBJECT);
    }

    /** Joins a stage, surfacing the failure itself rather than the wrapper. */
    private static StepOutcome joined(CompletionStage<StepOutcome> stage) {
        try {
            return stage.toCompletableFuture().join();
        }
        catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw e;
        }
    }

    private static ResolvedRecord resolve(StepOutcome outcome, RecordView original) {
        return ((StepEdit) outcome).edit().resolve(original);
    }

    private static String headerValues(ResolvedRecord resolved, String name) {
        StringBuilder sb = new StringBuilder();
        for (HeaderView header : resolved.headers()) {
            if (header.name().equals(name)) {
                sb.append(header.value() == null ? "<null>" : read(header.value().duplicate())).append(',');
            }
        }
        return sb.toString();
    }

    // --- startup resolution ---

    @Test
    void configureResolvesTheNestedPayloadScopePluginAtStartup() {
        RecordTransform transform = configure(VALUE_UPPERCASE, payloadPlugins());

        assertThat(transform).isNotNull();
    }

    @Test
    void configureRejectsAnUnknownViaPluginAtStartup() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("NoSuchPlugin", java.util.Map.of()));

        assertThatThrownBy(() -> configure(config, payloadPlugins()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchPlugin")
                .hasMessageContaining("payload-scope");
    }

    @Test
    void configureRejectsAnL1RecordScopePluginInViaAtStartup() {
        Map<String, PayloadTransformService<?>> onlyPayloadScope = payloadPlugins();
        // RecordingPlugin is not a PayloadTransformService, so it cannot be found through the L2 registry either;
        // even a direct hit as an L1 plugin does not make it legal in via
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("RecordingPlugin", new RecordingPlugin.Config("x")));

        assertThatThrownBy(() -> new ApplyTo().configure(config, l2Context(onlyPayloadScope)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("RecordingPlugin")
                .hasMessageContaining("payload-scope");
    }

    @Test
    void configureWrapsViaConfigureFailures() {
        PayloadTransformService<Object> throwing = new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                throw new IllegalStateException("kaboom");
            }
        };
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ThrowingPayload", throwing);
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("ThrowingPayload", java.util.Map.of()));

        assertThatThrownBy(() -> configure(config, plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("ThrowingPayload")
                .hasMessageContaining("failed to configure");
    }

    @Test
    void configureRejectsAViaReturningNullTransform() {
        PayloadTransformService<Object> nullTransform = new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return null;
            }
        };
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("NullPayload", nullTransform);
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("NullPayload", java.util.Map.of()));

        assertThatThrownBy(() -> configure(config, plugins))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NullPayload");
    }

    @Test
    void closeForwardsToTheNestedPayloadScopeService() {
        var tracking = new TrackingPayloadTransformService();
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("TrackingPayload", tracking);
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("TrackingPayload", java.util.Map.of()));
        ApplyTo plugin = new ApplyTo();
        RecordTransform transform = plugin.configure(config, l2Context(plugins));

        plugin.close(transform);

        assertThat(tracking.closed).hasSize(1);
    }

    // --- the presence model ---

    @Test
    void absentValuePassesThroughByDefault() {
        RecordTransform transform = configure(VALUE_UPPERCASE, payloadPlugins());
        RecordView record = record(bytes("k"), null, new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void absentValueFailingInsideTheViaFailsTheRecordWithAttribution() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("FailOnNullStub", failingNullPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("FailOnNullStub", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), null, new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("FailOnNullStub")
                .hasMessageContaining("value")
                .hasMessageContaining("absent");
    }

    @Test
    void absentValueClearIsKeep() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), null, new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void absentKeyPassesThroughByDefault() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordKey"), new Via("UpperCasePayload", new UpperCasePayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(null, bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void absentKeyClearIsKeep() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordKey"), new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(null, bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void absentHeaderWithNullValueFlowsThroughThePipelineAsNull() {
        List<Payload> seen = new ArrayList<>();
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("RecorderPayload", recordingCasePlugin(seen));
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"), new Via("RecorderPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", null),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(seen).containsExactly(Payload.Null.INSTANCE);
        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
        assertThat(resolve(out, record).headers()).extracting(HeaderView::name).containsExactly("x-auth");
        assertThat(resolve(out, record).headers().get(0).value()).isNull();
    }

    @Test
    void absentHeaderClearRemovesEveryHeaderWithTheName() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"), new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", null),
                new RecordHeader("other", "keep".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-auth", null),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(headerValues(resolve(out, record), "x-auth")).isEqualTo("");
        assertThat(resolve(out, record).headers()).extracting(HeaderView::name).containsExactly("other");
    }

    @Test
    void zeroByteHeaderOccurrenceFlowsAsEmptyNotNull() {
        List<Payload> seen = new ArrayList<>();
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("RecorderPayload", recordingCasePlugin(seen));
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-empty)"), new Via("RecorderPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-empty", new byte[0]),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(seen).containsExactly(Payload.Empty.INSTANCE);
        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
        assertThat(resolve(out, record).headers().get(0).value()).isNotNull();
        assertThat(resolve(out, record).headers().get(0).value().remaining()).isZero();
    }

    @Test
    void nullValuedHeaderOccurrenceSynthesizedByViaBecomesValued() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("SynthesizerPayload", synthesizingPlugin("backfill"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"), new Via("SynthesizerPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", null),
                new RecordHeader("x-keep", "keep".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).hasSize(2);
        assertThat(read(resolved.headers().get(0).value().duplicate())).isEqualTo("backfill");
        assertThat(read(resolved.headers().get(1).value().duplicate())).isEqualTo("keep");
    }

    @Test
    void nullValuedOccurrenceIsKeptOnPassthrough() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-upper)"),
                new Via("UpperCasePayload", new UpperCasePayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-upper", null),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
        assertThat(resolve(out, record).headers().get(0).value()).isNull();
    }

    @Test
    void viaSynthesizingAPresentMemberMaterializesTheValue() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("SynthesizerPayload", synthesizingPlugin("backfill"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("SynthesizerPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), null, new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.hasValue()).isTrue();
        assertThat(read(resolved.value().duplicate())).isEqualTo("backfill");
    }

    @Test
    void viaVotingEmptySetsAZeroByteValue() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("EmptyPayload", emptyPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("EmptyPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.hasValue()).isTrue();
        assertThat(resolved.value().remaining()).isZero();
    }

    @Test
    void viaVotingEmptySetsAZeroByteHeaderOccurrence() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("EmptyPayload", emptyPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"), new Via("EmptyPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", null),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).hasSize(1);
        assertThat(resolved.headers().get(0).value()).isNotNull();
        assertThat(resolved.headers().get(0).value().remaining()).isZero();
    }

    // --- member transformation ---

    @Test
    void valueIsTransformedAndOtherMembersAreUntouched() {
        RecordTransform transform = configure(VALUE_UPPERCASE, payloadPlugins());
        RecordView record = record(bytes("keepme"), bytes("abc"), new Header[]{ new RecordHeader("h", "x".getBytes(StandardCharsets.UTF_8)) });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(read(resolved.value().duplicate())).isEqualTo("ABC");
        assertThat(read(resolved.key().duplicate())).isEqualTo("keepme");
        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("h");
    }

    @Test
    void keyIsTransformedWhenTargeted() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordKey"), new Via("UpperCasePayload", new UpperCasePayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("abc"), bytes("untouched"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(read(resolve(out, record).key().duplicate())).isEqualTo("ABC");
        assertThat(read(resolve(out, record).value().duplicate())).isEqualTo("untouched");
    }

    @Test
    void headerTargetTransformsEveryOccurrenceWithTheExactName() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"),
                new Via("UpperCasePayload", new UpperCasePayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", "aaa".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-other", "bbb".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-auth", "ccc".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(headerValues(resolved, "x-auth")).isEqualTo("AAA,CCC,");
        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-auth", "x-other", "x-auth");
        assertThat(read(resolved.headers().get(1).value().duplicate())).isEqualTo("bbb");
    }

    @Test
    void headerTargetMatchesTheExactNameOnly() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"),
                new Via("UpperCasePayload", new UpperCasePayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth-extra", "aaa".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("X-AUTH", "bbb".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void identityPayloadLeavesTheRecordUntouched() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("EchoPayload", new EchoPayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void identityPayloadOnAllMatchingHeadersLeavesTheRecordUntouched() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"), new Via("EchoPayload", new EchoPayload.Config()));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{ new RecordHeader("x-auth", "aaa".getBytes(StandardCharsets.UTF_8)) });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    // --- the failure channel ---

    @Test
    void theDefaultRecoverLeavesTheFailureStanding() {
        // while a failure is standing this step's transform is not invoked; the default recover re-throws the cause
        RecordTransform transform = configure(VALUE_UPPERCASE, payloadPlugins());
        StepFailure failure = new StepFailure(new PermanentTransformException("origin"), 1, "other-step");
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.recover(failure, input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void payloadScopeFailureFailsTheStageWithTheViaPluginNamed() {
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                new Via("FailingPayload", new FailingPayload.Config("payload is not JSON")));
        RecordTransform transform = configure(config, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class)
                .isNotInstanceOf(TemporaryTransformException.class)
                .hasMessageContaining("FailingPayload")
                .hasMessageContaining("value")
                .hasMessageContaining("payload is not JSON");
    }

    /** A payload-scope plugin that fails the member with the given exception, throwing synchronously. */
    private static PayloadTransformService<Object> syncFailingPlugin(java.util.function.Supplier<RuntimeException> failure) {
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    throw failure.get();
                };
            }
        };
    }

    /** A payload-scope plugin that fails the member with the given exception via a failed stage. */
    private static PayloadTransformService<Object> asyncFailingPlugin(java.util.function.Supplier<RuntimeException> failure) {
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.failedFuture(failure.get());
            }
        };
    }

    private static RecordTransform transformVia(PayloadTransformService<Object> plugin, RecordMemberTarget target, Map<String, PayloadTransformService<?>> plugins) {
        plugins.put("Plug", plugin);
        var config = new ApplyToConfig(target, new Via("Plug", java.util.Map.of()));
        return configure(config, plugins);
    }

    @Test
    void temporaryPayloadFailurePropagatesAsTemporary() {
        RecordTransform transform = transformVia(syncFailingPlugin(() -> new TemporaryTransformException("registry down")),
                RecordMemberTarget.parse("recordValue"), payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TemporaryTransformException.class)
                .hasMessageContaining("Plug")
                .hasMessageContaining("'value'")
                .hasMessageContaining("registry down")
                .hasCauseInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void temporaryPayloadFailureCompletedAsynchronouslyPropagatesAsTemporary() {
        RecordTransform transform = transformVia(asyncFailingPlugin(() -> new TemporaryTransformException("registry down")),
                RecordMemberTarget.parse("recordValue"), payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TemporaryTransformException.class)
                .hasMessageContaining("Plug")
                .hasMessageContaining("'value'")
                .hasCauseInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void subclassedTemporaryFailureIsRecognisedAcrossTheSeam() {
        RecordTransform transform = transformVia(syncFailingPlugin(RegistryUnavailableStub::new),
                RecordMemberTarget.parse("recordValue"), payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TemporaryTransformException.class)
                .hasCauseInstanceOf(RegistryUnavailableStub.class);
    }

    @Test
    void permanentPayloadFailurePropagatesAsPermanent() {
        RecordTransform transform = transformVia(syncFailingPlugin(() -> new PermanentTransformException("malformed")),
                RecordMemberTarget.parse("recordValue"), payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class)
                .isNotInstanceOf(TemporaryTransformException.class)
                .hasMessageContaining("Plug")
                .hasMessageContaining("'value'")
                .hasCauseInstanceOf(PermanentTransformException.class);
    }

    @Test
    void nestedHeaderFailureMessageNamesTheHeader() {
        RecordTransform transform = transformVia(syncFailingPlugin(() -> new TemporaryTransformException("registry down")),
                RecordMemberTarget.parse("headersWithKey(x-auth)"), payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"),
                new Header[]{ new RecordHeader("x-auth", "aaaa".getBytes(StandardCharsets.UTF_8)) });

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TemporaryTransformException.class)
                .hasMessageContaining("header 'x-auth'");
    }

    private static final class RegistryUnavailableStub extends TemporaryTransformException {
        private RegistryUnavailableStub() {
            super("registry down");
        }
    }

    @Test
    void payloadScopeStageCompletingWithNullFailsTheStage() {
        PayloadTransformService<Object> nullOut = new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture((Result<Payload>) null);
            }
        };
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("NullOutPayload", nullOut);
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("NullOutPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TransformException.class)
                .hasMessageContaining("null");
    }

    // --- the Result currency ---

    private static PayloadTransformService<Object> problemsPlugin(String message) {
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture(
                        Result.problems(List.of(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem("parse", "/", message))));
            }
        };
    }

    private static PayloadTransformService<Object> clearPlugin() {
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture(Result.clear());
            }
        };
    }

    private static PayloadTransformService<Object> nullValuePlugin() {
        // votes "the member ends absent" — Value carrying a Payload.Null
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture(
                        Result.value(Payload.Null.INSTANCE));
            }
        };
    }

    private static PayloadTransformService<Object> failingNullPlugin() {
        // a gate-shaped plugin: fails the absent member permanently, naming itself
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    if (member instanceof Payload.Null) {
                        return java.util.concurrent.CompletableFuture.failedFuture(
                                new PermanentTransformException("FailOnNullStub: the member is absent"));
                    }
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> recordingCasePlugin(List<Payload> seen) {
        // records the presence case it was handed, passes the payload through
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    seen.add(member);
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> synthesizingPlugin(String value) {
        // votes Value(Present(configured bytes)) for an absent member; passthrough otherwise
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    if (member instanceof Payload.Null) {
                        return java.util.concurrent.CompletableFuture.completedFuture(
                                Result.value(Payload.ofBytes(ByteBuffer.wrap(bytes.clone()))));
                    }
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> emptyPlugin() {
        // votes Value(Empty) for every member
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture(Result.value(Payload.Empty.INSTANCE));
            }
        };
    }

    @Test
    void problemsFromViaFailPermanentlyNamingThePluginAndMember() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ProblemsPayload", problemsPlugin("payload is not JSON"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("ProblemsPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("not json"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("ProblemsPayload")
                .hasMessageContaining("'value'")
                .hasMessageContaining("parse")
                .hasMessageContaining("payload is not JSON");
    }

    @Test
    void problemsFromViaOnAHeaderFailPermanentlyNamingTheHeaderTarget() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ProblemsPayload", problemsPlugin("payload is not JSON"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"),
                new Via("ProblemsPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{ new RecordHeader("x-auth", "abc".getBytes(StandardCharsets.UTF_8)) });

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("ProblemsPayload")
                .hasMessageContaining("x-auth");
    }

    @Test
    void clearFromViaTombstonesTheValue() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.hasKey()).isTrue();
        assertThat(resolved.hasValue()).isFalse();
    }

    @Test
    void clearFromViaTombstonesTheKey() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordKey"), new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.hasKey()).isFalse();
        assertThat(resolved.hasValue()).isTrue();
    }

    @Test
    void clearFromViaRemovesEveryOccurrenceOfTheNamedHeader() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("ClearPayload", clearPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"),
                new Via("ClearPayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", "aaa".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-keep", "keep".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-auth", null), // null-valued occurrences are removed too
                new RecordHeader("x-auth", "bbb".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-keep");
    }

    @Test
    void valueVotingNullEndsTheValueAbsent() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("NullValuePayload", nullValuePlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("NullValuePayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.hasValue()).isFalse();
    }

    @Test
    void valueVotingNullDropsThatHeaderOccurrence() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("NullValuePayload", nullValuePlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-auth)"),
                new Via("NullValuePayload", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("v"), new Header[]{
                new RecordHeader("x-auth", "aaa".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-keep", "keep".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-keep");
    }

    @Test
    void emptyMemberIsTransformedAsZeroBytes() {
        // a zero-byte member exists; it reaches the pipeline as Payload.Empty (not Null), and the bridge
        // sets the member to whatever the via produces (here: unchanged, so the record is untouched)
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("EchoPayload", new EchoPayload());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("EchoPayload", new EchoPayload.Config()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), ByteBuffer.wrap(new byte[0]), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    // --- header operations accumulated by the nested step (payload header editing) ---

    private static PayloadTransformService<Object> stampPlugin(String key, @Nullable String value) {
        // appends key=value (or a null-valued header when value is null) and passes the member through
        byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader(key, bytes == null ? null : bytes.clone());
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> unstampPlugin(String key, java.util.concurrent.atomic.AtomicBoolean removed) {
        // removes the last occurrence of key (recording whether there was one) and passes the member through
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    removed.set(ctx.removeLastHeader(key));
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> appendThenRemovePlugin(String key) {
        // appends key, then removes it again — the operations must cancel out at the fold
        byte[] bytes = "trace".getBytes(StandardCharsets.UTF_8);
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader(key, bytes.clone());
                    ctx.removeLastHeader(key);
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    private static PayloadTransformService<Object> appendThenProblemsPlugin(String key) {
        // appends key, then fails the member with Problems — the addition must be discarded wholesale
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader(key, new byte[]{ 1 });
                    return java.util.concurrent.CompletableFuture.completedFuture(
                            Result.problems(List.of(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem("parse", "/", "boom"))));
                };
            }
        };
    }

    private static PayloadTransformService<Object> appendThenClearPlugin(String key) {
        // appends key, then votes Clear — the addition must be discarded wholesale
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader(key, new byte[]{ 1 });
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.clear());
                };
            }
        };
    }

    private static PayloadTransformService<Object> upperCaseStampingPlugin() {
        // uppercases the member's bytes and appends x-stamp — used for the header-target fold
        return new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader("x-stamp", new byte[]{ 1 });
                    if (member instanceof Payload.Present) {
                        ByteBuffer in = member.bytes();
                        byte[] out = new byte[in.remaining()];
                        in.get(out);
                        for (int i = 0; i < out.length; i++) {
                            if (out[i] >= 'a' && out[i] <= 'z') {
                                out[i] -= 32;
                            }
                        }
                        return java.util.concurrent.CompletableFuture.completedFuture(
                                Result.value(Payload.ofBytes(ByteBuffer.wrap(out))));
                    }
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        };
    }

    @Test
    void appendHeaderStampsTheHeaderOnAValueOutcome() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("Stamper", stampPlugin("x-stamp", "stamped"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("Stamper", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-stamp");
        assertThat(read(resolved.headers().get(0).value().duplicate())).isEqualTo("stamped");
        assertThat(read(resolved.value().duplicate())).isEqualTo("abc"); // the step passes the member through unchanged
        assertThat(((StepEdit) out).edit().editsHeaders()).isTrue();
        assertThat(((StepEdit) out).edit().editsValue()).isFalse();
    }

    @Test
    void appendHeaderWithNullValueProducesANullValuedHeader() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("NullStamper", stampPlugin("x-stamp", null));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("NullStamper", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).hasSize(1);
        assertThat(resolved.headers().get(0).name()).isEqualTo("x-stamp");
        assertThat(resolved.headers().get(0).value()).isNull();
    }

    @Test
    void removeLastHeaderRemovesTheLastOccurrenceAndReportsTrue() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        var removed = new java.util.concurrent.atomic.AtomicBoolean();
        plugins.put("Unstamper", unstampPlugin("x-dup", removed));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("Unstamper", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-dup", "first".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-keep", "keep".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-dup", "second".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(removed.get()).isTrue();
        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-dup", "x-keep");
        assertThat(read(resolved.headers().get(0).value().duplicate())).isEqualTo("first");
    }

    @Test
    void removeLastHeaderOnAnAbsentKeyReportsFalseAndChangesNothing() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        var removed = new java.util.concurrent.atomic.AtomicBoolean(true);
        plugins.put("Unstamper", unstampPlugin("x-absent", removed));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("Unstamper", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-keep", "keep".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(removed.get()).isFalse();
        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-keep");
    }

    @Test
    void appendThenRemoveOfTheSameKeyCancelsOut() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("AppendThenRemove", appendThenRemovePlugin("x-trace"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("AppendThenRemove", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-trace", "wire".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        // the wire occurrence is untouched; the appended one was removed again by the step itself
        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-trace");
        assertThat(read(resolved.headers().get(0).value().duplicate())).isEqualTo("wire");
        assertThat(read(resolved.value().duplicate())).isEqualTo("abc"); // the member is passed through as-is
    }

    @Test
    void multipleAppendsInOneInvocationKeepCallOrder() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("TwoStamps", new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader("x-one", new byte[]{ 1 });
                    ctx.appendHeader("x-two", new byte[]{ 2 });
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        });
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("TwoStamps", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-one", "x-two");
    }

    @Test
    void chainLinksAccumulateInCallOrderAndAFailureDiscardsAllAdditions() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("StampA", stampPlugin("x-a", "a"));
        plugins.put("StampB", stampPlugin("x-b", "b"));
        plugins.put("Chain", new io.github.tombentley.kroxylicious.manipulation.plugins.Chain());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                new Via("Chain", new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Config(List.of(
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("StampA", null),
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("StampB", null)))));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-a", "x-b");

        // a failing link discards every link's additions wholesale — nothing is emitted
        var failingConfig = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                new Via("Chain", new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Config(List.of(
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("StampA", null),
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("FailingPayload",
                                new FailingPayload.Config("kaboom"))))));
        RecordTransform failingTransform = configure(failingConfig, plugins);
        assertThatThrownBy(() -> joined(failingTransform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(TransformException.class)
                .hasMessageContaining("kaboom");
    }

    @Test
    void problemsDiscardTheAccumulatedOperations() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("AppendThenProblems", appendThenProblemsPlugin("x-stamp"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("AppendThenProblems", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        assertThatThrownBy(() -> joined(transform.transform(input(record, RecordEdit.keep()))))
                .isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void clearDiscardsTheAccumulatedOperations() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("AppendThenClear", appendThenClearPlugin("x-stamp"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("AppendThenClear", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.value()).isNull(); // the member was cleared
        assertThat(resolved.headers()).isEmpty(); // the stamp is not
    }

    @Test
    void zeroHeaderOperationsKeepTheEmissionReferenceIdenticalToKeep() {
        var echoConfig = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                new Via("EchoPayload", new EchoPayload.Config()));
        RecordTransform transform = configure(echoConfig, payloadPlugins());
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(out).isInstanceOf(StepEdit.class);
        assertThat(((StepEdit) out).edit()).isSameAs(RecordEdit.keep()); // reference-identical, not just equivalent

        // an unchanged member with header operations emits only the header edit
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("Stamp", stampPlugin("x-stamp", "s"));
        var stampConfig = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("Stamp", java.util.Map.of()));
        RecordTransform stampTransform = configure(stampConfig, plugins);
        RecordView stampRecord = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome stamped = joined(stampTransform.transform(input(stampRecord, RecordEdit.keep())));

        assertThat(((StepEdit) stamped).edit().editsHeaders()).isTrue();
        assertThat(((StepEdit) stamped).edit().editsValue()).isFalse();
        assertThat(((StepEdit) stamped).edit().editsKey()).isFalse();
    }

    @Test
    void headersSnapshotDoesNotReflectTheStepsOwnOperations() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        var snapshot = new java.util.concurrent.atomic.AtomicReference<List<HeaderView>>();
        var after = new java.util.concurrent.atomic.AtomicReference<List<HeaderView>>();
        plugins.put("Probe", new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    snapshot.set(ctx.headers());
                    ctx.appendHeader("x-stamp", new byte[]{ 1 });
                    after.set(ctx.headers());
                    ctx.removeLastHeader("x-stamp");
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        });
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("Probe", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-wire", "wire".getBytes(StandardCharsets.UTF_8)),
        });

        joined(transform.transform(input(record, RecordEdit.keep())));

        assertThat(snapshot.get()).extracting(HeaderView::name).containsExactly("x-wire");
        assertThat(after.get()).extracting(HeaderView::name).containsExactly("x-wire"); // append is invisible to headers()
    }

    @Test
    void appendThenRemoveSeesEarlierOperationsInCallOrder() {
        // append x-x, append x-y, removeLast(x-y): the appended x-y goes, x-x stays
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("TwoAppendsOneRemove", new PayloadTransformService<>() {
            @Override
            public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
                return (member, ctx) -> {
                    ctx.appendHeader("x-x", new byte[]{ 1 });
                    ctx.appendHeader("x-y", new byte[]{ 2 });
                    ctx.removeLastHeader("x-y");
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                };
            }
        });
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via("TwoAppendsOneRemove", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).extracting(HeaderView::name).containsExactly("x-x");
    }

    @Test
    void removeLastHeaderInAChainLinkSeesAppendsFromEarlierLinks() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        var removed = new java.util.concurrent.atomic.AtomicBoolean();
        plugins.put("StampA", stampPlugin("x-trace", "a"));
        plugins.put("UnstampB", unstampPlugin("x-trace", removed));
        plugins.put("Chain", new io.github.tombentley.kroxylicious.manipulation.plugins.Chain());
        var config = new ApplyToConfig(RecordMemberTarget.parse("recordValue"),
                new Via("Chain", new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Config(List.of(
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("StampA", null),
                        new io.github.tombentley.kroxylicious.manipulation.plugins.Chain.Step("UnstampB", null)))));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[0]);

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(removed.get()).isTrue(); // B saw A's append
        assertThat(resolved.headers()).isEmpty(); // and the append/remove cancelled out
    }

    @Test
    void headerTargetFoldStampsOncePerOccurrence() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("UpperCaseStamping", upperCaseStampingPlugin());
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-target)"),
                new Via("UpperCaseStamping", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-target", "one".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-other", "untouched".getBytes(StandardCharsets.UTF_8)),
                new RecordHeader("x-target", "two".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        // both occurrences were rewritten, and the context is per record: each invocation of the
        // stage appended x-stamp, so the fold carries two stamps — exactly the documented behaviour
        assertThat(resolved.headers()).extracting(HeaderView::name)
                .containsExactly("x-target", "x-other", "x-target", "x-stamp", "x-stamp");
        assertThat(read(resolved.headers().get(0).value().duplicate())).isEqualTo("ONE");
        assertThat(read(resolved.headers().get(2).value().duplicate())).isEqualTo("TWO");
    }

    @Test
    void headerTargetClearDiscardsTheAccumulatedOperations() {
        Map<String, PayloadTransformService<?>> plugins = payloadPlugins();
        plugins.put("AppendThenClear", appendThenClearPlugin("x-stamp"));
        var config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-target)"),
                new Via("AppendThenClear", java.util.Map.of()));
        RecordTransform transform = configure(config, plugins);
        RecordView record = record(bytes("k"), bytes("abc"), new Header[]{
                new RecordHeader("x-target", "one".getBytes(StandardCharsets.UTF_8)),
        });

        StepOutcome out = joined(transform.transform(input(record, RecordEdit.keep())));
        ResolvedRecord resolved = resolve(out, record);

        assertThat(resolved.headers()).isEmpty(); // Clear removed the occurrence; the stamp is discarded with it
    }

    private static final class TrackingPayloadTransformService implements PayloadTransformService<Object> {

        private final java.util.List<PayloadTransform> closed = new java.util.ArrayList<>();

        @Override
        public PayloadTransform configure(Object config, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext context) {
            return (member, ctx) -> java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
        }

        @Override
        public void close(PayloadTransform created) {
            closed.add(created);
        }
    }
}
