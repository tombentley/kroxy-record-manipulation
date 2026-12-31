/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.ReadJsonConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.WriteJsonConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@link WriteJson} step: the canonical re-tag of both member shapes, the no-op rule for framed members,
 * the identity ride, and the failure taxonomy. Trees are minted with the actual {@link ReadJson} reader — no
 * registry, no network.
 */
class WriteJsonTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final FileSchemaId FILE_ID = new FileSchemaId("JSON", "ab".repeat(32));

    private static final PayloadInitializationContext NO_SERVICES = new PayloadInitializationContext() {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new PluginConfigurationException("no plugins in this test");
        }

        @Override
        public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
            throw new PluginConfigurationException("no registry in this test");
        }
    };

    private static PayloadTransform writer() {
        return new WriteJson().configure(new WriteJsonConfig(), NO_SERVICES);
    }

    private static PayloadTransform reader() {
        return new ReadJson().configure(new ReadJsonConfig(null, null), NO_SERVICES);
    }

    private static SchemaEntry jsonEntry(SchemaId id) {
        Object artifact = new JsonSchemaCompiler().compile(id, "{\"type\":\"object\"}");
        return SchemaEntry.of(id, "JSON", Map.of(TreeType.Jackson2.INSTANCE, artifact), Map.of());
    }

    private static Payload readSchemaless(String document) {
        Result<Payload> result = reader().apply(Payload.ofBytes(ByteBuffer.wrap(document.getBytes(StandardCharsets.UTF_8))),
                PayloadContext.simple()).toCompletableFuture().join();
        return ((Result.Value<Payload>) result).root();
    }

    private static Payload readFramed(long id, String document) {
        SchemaEntry entry = jsonEntry(new ContentId((int) id));
        byte[] body = document.getBytes(StandardCharsets.UTF_8);
        byte[] member = frame(id, body);
        Payload.SchemaTagged tagged = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                ByteBuffer.wrap(body), ByteBuffer.wrap(member), null);
        Result<Payload> result = reader().apply(tagged, PayloadContext.simple()).toCompletableFuture().join();
        return ((Result.Value<Payload>) result).root();
    }

    private static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    private static Throwable await(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Throwable t = stage.handle((result, error) -> error).toCompletableFuture().join();
        while (t instanceof CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Payload resultValue(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        try {
            Result<Payload> result = stage.toCompletableFuture().get();
            assertThat(result).isInstanceOf(Result.Value.class);
            return ((Result.Value<Payload>) result).root();
        }
        catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    @Test
    void aFramedMemberTransitsReferenceIdenticalAndReEmitsByteIdentically() {
        String document = "{ \"s\" : \"tofu\" }";
        Payload member = readFramed(42L, document);
        Payload result = resultValue(writer().apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
        assertThat(copy(result.bytes())).containsExactly(frame(42L, document.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() {
        Payload member = readFramed(42L, "{ \"s\" : \"tofu\" }");
        Payload result = resultValue(new WriteJson().configure(null, NO_SERVICES).apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
    }

    @Test
    void anUnframedSchemalessMemberIsRetaggedAndReEncodesCanonically() {
        Payload member = readSchemaless("{ \"s\" : \"tofu\" }");
        Payload result = resultValue(writer().apply(member, PayloadContext.simple()));

        assertThat(result).isNotSameAs(member);
        assertThat(result.framing()).isNull();
        assertThat(new String(copy(result.bytes()), StandardCharsets.UTF_8)).isEqualTo("{\"s\":\"tofu\"}");
        // downstream tag equality: the re-tagged member still reuses the tree through the bare codec
        Object tree = PayloadContext.simple().read(result, new JsonCodec());
        assertThat(((JsonNode) tree).get("s").asText()).isEqualTo("tofu");
    }

    @Test
    void anUneditedUnframedMemberDoesNotReemitVerbatimOnceThisStepIsConfigured() {
        // the canonical encoder normalises whitespace — the documented, opt-in behaviour of this step
        String document = "{ \"s\" : \"tofu\" }";
        Payload member = readSchemaless(document);
        Payload result = resultValue(writer().apply(member, PayloadContext.simple()));
        assertThat(new String(copy(result.bytes()), StandardCharsets.UTF_8)).isNotEqualTo(document);
    }

    @Test
    void anUnframedSchemafulMemberKeepsItsIdentity() {
        SchemaEntry entry = jsonEntry(FILE_ID);
        String document = "{\"s\":\"tofu\"}";
        byte[] body = document.getBytes(StandardCharsets.UTF_8);
        Payload bare = Payload.Tree.of(new JsonCodec(), readTree(document), ByteBuffer.wrap(body),
                FILE_ID, "JSON", entry);
        Payload result = resultValue(writer().apply(bare, PayloadContext.simple()));

        assertThat(result.schemaId()).isEqualTo(FILE_ID);
        assertThat(result.rawSchemaType()).isEqualTo("JSON");
        assertThat(result.resolvedSchema()).isSameAs(entry);
    }

    private static JsonNode readTree(String document) {
        try {
            return MAPPER.readTree(document);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void theWritersTreeAcceptsAThirdPartyCodecProducedMember() {
        // a third-party shell carrying the same framing family is re-tagged, not rejected
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] body = "{\"s\":\"tofu\"}".getBytes(StandardCharsets.UTF_8);
        Payload member = readFramed(42L, new String(body, StandardCharsets.UTF_8));
        Payload direct = Payload.Tree.of(new ConfluentJsonCodec(42L), (JsonNode) ((Payload.Tree) member).tree(),
                ByteBuffer.wrap(frame(42L, body)), member.schemaId(), member.rawSchemaType(), member.resolvedSchema());
        Payload result = resultValue(writer().apply(direct, PayloadContext.simple()));
        // framed + canonical encoding — the member is already the writer's shape; transit verbatim
        assertThat(result).isSameAs(direct);
    }

    @Test
    void anAbsentMemberPassesThroughReferenceIdentical() {
        Result<Payload> result = writer().apply(Payload.Null.INSTANCE, PayloadContext.simple())
                .toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsPermanently() {
        Throwable error = await(writer().apply(Payload.Empty.INSTANCE, PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aBytesMemberFailsNamingTheMissingReadStep() {
        Payload member = Payload.ofBytes(ByteBuffer.wrap("{\"s\":1}".getBytes(StandardCharsets.UTF_8)));
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("Bytes")
                .hasMessageContaining("ReadJson");
    }

    @Test
    void aSchemaTaggedMemberFailsNamingTheMissingReadStep() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] body = "{\"s\":\"tofu\"}".getBytes(StandardCharsets.UTF_8);
        Payload member = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                ByteBuffer.wrap(body), ByteBuffer.wrap(frame(42L, body)), null);
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("Tree")
                .hasMessageContaining("ReadJson");
    }

    @Test
    void aTreeOfAForeignRawTypeFailsNamingIt() {
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        Payload member = Payload.Tree.of(new JsonCodec(), tree, null, new ContentId(42), "AVRO", null);
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("AVRO")
                .hasMessageContaining("JSON");
    }

    @Test
    void aHeaderFramedMemberTransitsReferenceIdentical() {
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        PayloadCodec<JsonNode> shell = new HeaderJsonCodec(7L, "__value_schema_id", 4);
        Payload member = Payload.Tree.of(shell, tree, null, new ContentId(7), "JSON", null);
        Payload result = resultValue(writer().apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
    }

    @Test
    void aFramedMemberReportingANonCanonicalEncodingFromAForeignFamilyFailsNamingIt() {
        // a JSON member whose framing does not report the canonical encoding is re-tagged — and a
        // framing family this writer does not know fails the re-tag, naming the family
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        PayloadCodec<JsonNode> foreign = new ForeignFramingJsonCodec("xml");
        Payload member = Payload.Tree.of(foreign, tree, null, new ContentId(42), "JSON", null);
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("glue");
    }

    @Test
    void aFramedMemberReportingTheCanonicalEncodingFromAForeignFamilyRidesReferenceIdentical() {
        // the canonical encoding is observable and equal — the member is carried untouched; the
        // writer never has to name the unknown family
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        PayloadCodec<JsonNode> foreign = new ForeignFramingJsonCodec("strict");
        Payload member = Payload.Tree.of(foreign, tree, null, new ContentId(42), "JSON", null);
        Payload result = resultValue(writer().apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
    }

    @Test
    void aFramedConfluentMemberWithAHeaderDescriptorFailsNamingIt() {
        // an in-band family never names a header; reported with a non-canonical encoding, the re-tag
        // path refuses the malformed descriptor
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        PayloadCodec<JsonNode> malformed = new MalformedConfluentJsonCodec("xml", "not-allowed-on-confluent");
        Payload member = Payload.Tree.of(malformed, tree, null, new ContentId(42), "JSON", null);
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("confluent")
                .hasMessageContaining("header");
    }

    @Test
    void aFramedMemberCarryingANonRegistryIdentityFailsOnTheReTagPath() {
        // an unframed member never needs a registry id; a framed one carrying a file id cannot mint a shell
        // (confluent-shaped framing, non-canonical encoding ⇒ the re-tag path, where the id is needed)
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("s", "tofu");
        PayloadCodec<JsonNode> malformed = new MalformedConfluentJsonCodec("xml", null);
        Payload member = Payload.Tree.of(malformed, tree, null, FILE_ID, "JSON", null);
        Throwable error = await(writer().apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("non-registry schema identity");
    }

    private record ForeignFramingJsonCodec(String encoding)
            implements PayloadCodec<JsonNode>, io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec {
        @Override
        public CodecTag tag() {
            return new CodecTag(ForeignFramingJsonCodec.class, 42L);
        }

        @Override
        public JsonNode read(ByteBuffer bytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer write(JsonNode tree) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Class<JsonNode> treeType() {
            return JsonNode.class;
        }

        @Override
        public @edu.umd.cs.findbugs.annotations.Nullable io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing() {
            return new io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing() {
                @Override
                public String family() {
                    return "glue";
                }

                @Override
                public int prefixLength() {
                    return 0;
                }

                @Override
                public String header() {
                    return "glue-header";
                }

                @Override
                public int idBytes() {
                    return 4;
                }

                @Override
                public String encoding() {
                    return encoding;
                }

                @Override
                public byte[] encode(Object schemaId) {
                    return new byte[]{ 0 };
                }
            };
        }
    }

    private record MalformedConfluentJsonCodec(String encoding, @edu.umd.cs.findbugs.annotations.Nullable String headerOverride)
            implements PayloadCodec<JsonNode>, io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec {
        @Override
        public CodecTag tag() {
            return new CodecTag(MalformedConfluentJsonCodec.class, 42L);
        }

        @Override
        public JsonNode read(ByteBuffer bytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer write(JsonNode tree) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Class<JsonNode> treeType() {
            return JsonNode.class;
        }

        @Override
        public @edu.umd.cs.findbugs.annotations.Nullable io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing() {
            return new io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing() {
                @Override
                public String family() {
                    return "confluent";
                }

                @Override
                public int prefixLength() {
                    return 5;
                }

                @Override
                public String header() {
                    return headerOverride;
                }

                @Override
                public int idBytes() {
                    return 4;
                }

                @Override
                public String encoding() {
                    return encoding;
                }

                @Override
                public byte[] encode(Object schemaId) {
                    return new byte[]{ 0, 0, 0, 0, 42 };
                }
            };
        }
    }
}
