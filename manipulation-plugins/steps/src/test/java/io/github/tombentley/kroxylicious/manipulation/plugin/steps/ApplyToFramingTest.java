/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.core.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.ApplyToConfig.Via;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The boundary behaviours that make framed pipelines honest: the byte-compare downgrade (an unedited resolved
 * member emits {@code keep()} even though the payload object changed) and the out-of-band framing rewrite (the
 * captured header is rewritten with the carried id at the write-back — or left absent, or left untouched).
 * Plugin resolution is faked; the end-to-end path through the filter is covered by {@code ApplyToBridgeFilterTest}.
 */
class ApplyToFramingTest {

    private static final String TOPIC = "test-topic";
    private static final int PARTITION = 5;
    private static final Subject SUBJECT = Subject.anonymous();

    /** An echo codec that also describes its out-of-band framing (a header carrying a 4-byte id). */
    private static final class EchoCodec implements PayloadCodec<String>, FramedCodec, Framing {

        private final CodecTag tag;

        EchoCodec(long schemaId) {
            if (schemaId < Integer.MIN_VALUE || schemaId > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("schemaId does not fit a signed 32-bit content id");
            }
            this.tag = new CodecTag(EchoCodec.class, new io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId((int) schemaId));
        }

        @Override
        public CodecTag tag() {
            return tag;
        }

        @Override
        public String read(ByteBuffer bytes) {
            byte[] b = new byte[bytes.remaining()];
            bytes.duplicate().get(b);
            return new String(b, StandardCharsets.UTF_8);
        }

        @Override
        public ByteBuffer write(String tree) {
            return ByteBuffer.wrap(tree.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public Class<String> treeType() {
            return String.class;
        }

        @Override
        public Framing framing() {
            return this;
        }

        @Override
        public String family() {
            return "header";
        }

        @Override
        public int prefixLength() {
            return 0;
        }

        @Override
        public String header() {
            return "__value_schema_id";
        }

        @Override
        public int idBytes() {
            return 4;
        }

        @Override
        public String encoding() {
            return "binary";
        }

        @Override
        public byte[] encode(Object schemaId) {
            final int id;
            if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId contentId) {
                id = contentId.value();
            }
            else if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32 globalId) {
                id = globalId.value();
            }
            else {
                throw new PermanentTransformException("expected a registry content id, not " + schemaId);
            }
            ByteBuffer out = ByteBuffer.allocate(4);
            out.putInt(id);
            return out.array();
        }
    }

    /** Re-hands the member out as a resolved payload carrying {@code targetId}: bytes identical, object new. */
    private static final class RetagPayload implements PayloadTransformService<RetagPayload.Config> {

        /** Target schema id, as a long for convenience in tests. */
        public record Config(Long targetId) {}

        @Override
        public PayloadTransform configure(Config config,
                                          io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext context) {
            return (member, context1) -> {
                if (member instanceof Payload.Null || member instanceof Payload.Empty) {
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                }
                String tree = context1.read(member, new EchoCodec(0));
                EchoCodec shell = new EchoCodec(config.targetId().intValue());
                return java.util.concurrent.CompletableFuture.completedFuture(
                        Result.value(Payload.Tree.of(shell, tree, member.bytes(),
                                new io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId(config.targetId().intValue()),
                                "ECHO", null)));
            };
        }
    }

    /** Re-hands the member out with an uppercased tree and a new carried id — bytes change, header must follow. */
    private static final class ReframePayload implements PayloadTransformService<RetagPayload.Config> {

        @Override
        public PayloadTransform configure(RetagPayload.Config config,
                                          io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext context) {
            return (member, context1) -> {
                if (member instanceof Payload.Null || member instanceof Payload.Empty) {
                    return java.util.concurrent.CompletableFuture.completedFuture(Result.value(member));
                }
                String tree = context1.read(member, new EchoCodec(0));
                EchoCodec shell = new EchoCodec(config.targetId().intValue());
                // no original retained: this one re-encodes
                return java.util.concurrent.CompletableFuture.completedFuture(
                        Result.value(Payload.Tree.of(shell, tree.toUpperCase(java.util.Locale.ROOT), null,
                                new io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId(config.targetId().intValue()),
                                "ECHO", null)));
            };
        }
    }

    private static RecordInitializationContext l2Context(Map<String, PayloadTransformService<?>> payloadPlugins) {
        return new RecordInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                Object found = payloadPlugins.get(implementationName);
                if (found == null) {
                    throw new PluginResolveFailure(implementationName);
                }
                return pluginClass.cast(found);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new io.kroxylicious.proxy.plugin.PluginConfigurationException("No services in these tests");
            }
        };
    }

    private static final class PluginResolveFailure extends RuntimeException {
        private PluginResolveFailure(String name) {
            super("no plugin named '" + name + "'");
        }
    }

    private static Map<String, PayloadTransformService<?>> plugins() {
        Map<String, PayloadTransformService<?>> plugins = new HashMap<>();
        plugins.put("Retag", new RetagPayload());
        plugins.put("Reframe", new ReframePayload());
        return plugins;
    }

    private static RecordTransform configure(ApplyToConfig config) {
        return new ApplyTo().configure(config, l2Context(plugins()));
    }

    private static RecordView record(@Nullable ByteBuffer key, @Nullable ByteBuffer value, Header[] wireHeaders) {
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

    private static TestStepInput input(RecordView record, RecordEdit accumulated) {
        return new TestStepInput(record, accumulated, TOPIC, PARTITION, SUBJECT);
    }

    private static ResolvedRecord resolve(StepOutcome outcome, RecordView original) {
        return ((StepEdit) outcome).edit().resolve(original);
    }

    private static StepOutcome joined(CompletionStage<StepOutcome> stage) {
        try {
            return stage.toCompletableFuture().get();
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static ByteBuffer bytes(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String read(ByteBuffer buffer) {
        byte[] out = new byte[buffer.remaining()];
        buffer.duplicate().get(out);
        return new String(out, StandardCharsets.UTF_8);
    }

    private static byte[] headerBytes(long id) {
        ByteBuffer out = ByteBuffer.allocate(4);
        out.putInt((int) id);
        return out.array();
    }

    private static RecordEdit keep() {
        return RecordEdit.keep();
    }

    private static ApplyToConfig valueConfig(String plugin, Object config) {
        return new ApplyToConfig(RecordMemberTarget.parse("recordValue"), new Via(plugin, config));
    }

    @Test
    void anUneditedMemberWithAStaleFramingHeaderKeepsItsBytesAndRewritesTheHeader() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{ new RecordHeader("__value_schema_id", headerBytes(42)) });
        RecordTransform transform = configure(valueConfig("Retag", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        ResolvedRecord resolved = resolve(outcome, record);
        assertThat(read(resolved.value().duplicate())).isEqualTo("hello"); // D7: the member is not reassembled
        HeaderView framing = resolved.headers().stream()
                .filter(h -> h.name().equals("__value_schema_id")).findFirst().orElseThrow();
        assertThat(read(framing.value().duplicate()).getBytes(StandardCharsets.UTF_8))
                .containsExactly(headerBytes(43));
        assertThat(((StepEdit) outcome).edit().isKeep()).isFalse();
    }

    @Test
    void anUneditedMemberWhoseFramingHeaderAlreadyCarriesTheCarriedIdIsKeep() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{ new RecordHeader("__value_schema_id", headerBytes(43)) });
        RecordTransform transform = configure(valueConfig("Retag", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        assertThat(((StepEdit) outcome).edit().isKeep()).isTrue();
    }

    @Test
    void anUneditedMemberWithoutTheFramingHeaderIsNotInjectedAndIsKeep() {
        RecordView record = record(null, bytes("hello"), new Header[0]);
        RecordTransform transform = configure(valueConfig("Retag", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        assertThat(((StepEdit) outcome).edit().isKeep()).isTrue();
        assertThat(resolve(outcome, record).headers()).noneMatch(h -> h.name().equals("__value_schema_id"));
    }

    @Test
    void everyOccurrenceOfTheFramingHeaderIsRewrittenUniformly() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{
                        new RecordHeader("__value_schema_id", headerBytes(42)),
                        new RecordHeader("other", "keep".getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("__value_schema_id", headerBytes(7)),
                });
        RecordTransform transform = configure(valueConfig("Retag", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        ResolvedRecord resolved = resolve(outcome, record);
        List<HeaderView> framing = resolved.headers().stream()
                .filter(h -> h.name().equals("__value_schema_id")).toList();
        assertThat(framing).hasSize(2);
        for (HeaderView occurrence : framing) {
            assertThat(read(occurrence.value().duplicate()).getBytes(StandardCharsets.UTF_8))
                    .containsExactly(headerBytes(43));
        }
        HeaderView other = resolved.headers().stream()
                .filter(h -> h.name().equals("other")).findFirst().orElseThrow();
        assertThat(read(other.value().duplicate())).isEqualTo("keep");
    }

    @Test
    void aNullValuedFramingHeaderIsRewrittenToTheCarriedId() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{ new RecordHeader("__value_schema_id", null) });
        RecordTransform transform = configure(valueConfig("Retag", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        ResolvedRecord resolved = resolve(outcome, record);
        HeaderView framing = resolved.headers().get(0);
        assertThat(framing.value()).isNotNull();
        assertThat(read(framing.value().duplicate()).getBytes(StandardCharsets.UTF_8)).containsExactly(headerBytes(43));
    }

    @Test
    void whenTheMemberAlsoChangedTheEditCarriesBothTheMemberAndTheHeader() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{ new RecordHeader("__value_schema_id", headerBytes(42)) });
        RecordTransform transform = configure(valueConfig("Reframe", new RetagPayload.Config(43L)));

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        ResolvedRecord resolved = resolve(outcome, record);
        assertThat(read(resolved.value().duplicate())).isEqualTo("HELLO"); // the member did change
        HeaderView framing = resolved.headers().get(0);
        assertThat(read(framing.value().duplicate()).getBytes(StandardCharsets.UTF_8)).containsExactly(headerBytes(43));
    }

    @Test
    void aHeaderOccurrenceWhoseBytesAreUnchangedIsNotRewrittenAndTheEditIsKeep() {
        RecordView record = record(null, bytes("hello"),
                new Header[]{ new RecordHeader("x-thing", "abc".getBytes(StandardCharsets.UTF_8)) });
        ApplyToConfig config = new ApplyToConfig(RecordMemberTarget.parse("headersWithKey(x-thing)"),
                new Via("Retag", new RetagPayload.Config(42L)));
        RecordTransform transform = configure(config);

        StepOutcome outcome = joined(transform.transform(input(record, keep())));

        assertThat(((StepEdit) outcome).edit().isKeep()).isTrue();
    }
}
