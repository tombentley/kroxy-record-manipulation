/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ConfluentJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.HeaderJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;

/**
 * Framed-mode behaviour, end to end against an in-process registry: members are Confluent- and header-framed
 * JSON produced by the read step; the carried entry rides the member; masks are applied in place and the
 * member is re-tagged with its own framing shell — the schema id and the framing descriptor are unchanged.
 * No registry call happens in the masking step itself.
 */
class JsonRedactionFramedTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String CARD_SCHEMA = """
            {"type":"object",
             "properties":{"card":{"type":"object",
                                   "properties":{"number":{"type":"string"},"cvv":{"type":"string"}},
                                   "required":["number","cvv"]},
                            "backup":{"type":"object",
                                      "properties":{"cvv":{"type":"string"}}},
                            "items":{"type":"array",
                                     "items":{"type":"object",
                                              "properties":{"b":{"type":"string"},"keep":{"type":"string"}},
                                              "required":["b","keep"]}}},
             "required":["card"]}""";

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of(new JsonSchemaCompiler())));
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private static JsonNode json(String literal) {
        try {
            return MAPPER.readTree(literal);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static JsonRedactionConfig.Mask mask(String path, String withJson) {
        return new JsonRedactionConfig.Mask(path, json(withJson));
    }

    private static JsonRedactionConfig.Mask mask(String path, JsonNode with) {
        return new JsonRedactionConfig.Mask(path, with);
    }

    private PayloadTransform masked(JsonRedactionConfig.Mask... entries) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("the masking step never consults a service in this test");
            }
        };
        return new JsonRedaction().configure(new JsonRedactionConfig(List.of(entries)), context);
    }

    /** The entry the resolving step would have fetched and compiled, fetched from the in-process registry. */
    private SchemaEntry carriedEntry(int schemaId) {
        try {
            return client.schemaForIdAsync(schemaId).toCompletableFuture().join();
        }
        catch (CompletionException e) {
            throw new IllegalStateException("the fixture registry could not serve schema id " + schemaId, e);
        }
    }

    /** The member a deframing head + ReadJson produce: Confluent-framed, tree-backed, identity riding. */
    private Payload resolvedMember(int schemaId, String document) {
        byte[] payload = document.getBytes(StandardCharsets.UTF_8);
        byte[] framed = new byte[5 + payload.length];
        framed[0] = 0x00;
        ByteBuffer.wrap(framed).putInt(1, schemaId);
        System.arraycopy(payload, 0, framed, 5, payload.length);
        return Payload.Tree.of(new ConfluentJsonCodec(schemaId), json(document), ByteBuffer.wrap(framed),
                new ContentId(schemaId), "JSON", carriedEntry(schemaId));
    }

    private static Result<Payload> outcome(PayloadTransform transform, Payload member) throws Exception {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Payload maskedMember(PayloadTransform transform, Payload member) throws Exception {
        Result<Payload> result = outcome(transform, member);
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        return ((Result.Value<Payload>) result).root();
    }

    private static JsonNode unframedTree(Payload member) throws Exception {
        ByteBuffer bytes = member.unframedBytes();
        byte[] body = new byte[bytes.remaining()];
        bytes.get(body);
        return MAPPER.readTree(body);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // framed members
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void aNestedFieldIsMaskedAndTheFramingIdIsUnchanged() throws Exception {
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1, "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}");

        Payload out = maskedMember(masked(mask("$.card.number", "\"0000-0000-0000-0000\"")), member);

        Assertions.assertThat(out).isNotSameAs(member);
        Assertions.assertThat(((ContentId) out.schemaId()).value()).isEqualTo(1);
        Assertions.assertThat(out.rawSchemaType()).isEqualTo("JSON");
        Assertions.assertThat(out.framing()).isNotNull();
        Assertions.assertThat(out.framing().family()).isEqualTo("confluent");
        Assertions.assertThat(unframedTree(out)).isEqualTo(
                json("{\"card\": {\"number\": \"0000-0000-0000-0000\", \"cvv\": \"999\"}}"));
    }

    @Test
    void everyCvvAtAnyDepthIsMasked() throws Exception {
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1,
                "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"},"
                        + " \"backup\": {\"cvv\": \"888\"}}");

        Payload out = maskedMember(masked(mask("$..cvv", "\"000\"")), member);

        Assertions.assertThat(unframedTree(out)).isEqualTo(
                json("{\"card\": {\"number\": \"1234\", \"cvv\": \"000\"},"
                        + " \"backup\": {\"cvv\": \"000\"}}"));
    }

    @Test
    void wildcardMasksEveryArrayItemMember() throws Exception {
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1,
                "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"},"
                        + " \"items\": [{\"b\": \"1\", \"keep\": \"k1\"}, {\"b\": \"2\", \"keep\": \"k2\"}]}");

        Payload out = maskedMember(masked(mask("$.items[*].b", "\"000\"")), member);

        Assertions.assertThat(unframedTree(out)).isEqualTo(
                json("{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"},"
                        + " \"items\": [{\"b\": \"000\", \"keep\": \"k1\"}, {\"b\": \"000\", \"keep\": \"k2\"}]}"));
    }

    @Test
    void aHeaderFramedMemberIsMaskedAndTheFramingDescriptorIsPreserved() throws Exception {
        registry.register(3, CARD_SCHEMA);
        byte[] payload = "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}".getBytes(StandardCharsets.UTF_8);
        Payload member = Payload.Tree.of(
                new HeaderJsonCodec(3, "__value_schema_id", HeaderFraming.INT32_BYTES), json(new String(payload, StandardCharsets.UTF_8)),
                ByteBuffer.wrap(payload), new ContentId(3), "JSON", carriedEntry(3));

        Payload out = maskedMember(masked(mask("$.card.cvv", "\"000\"")), member);

        Assertions.assertThat(out.framing()).isNotNull();
        Assertions.assertThat(out.framing().family()).isEqualTo("header");
        Assertions.assertThat(out.framing().header()).isEqualTo("__value_schema_id");
        Assertions.assertThat(((ContentId) out.schemaId()).value()).isEqualTo(3);
        ByteBuffer outBytes = out.bytes();
        byte[] body = new byte[outBytes.remaining()];
        outBytes.get(body);
        Assertions.assertThat(MAPPER.readTree(body)).isEqualTo(
                json("{\"card\": {\"number\": \"1234\", \"cvv\": \"000\"}}"));
    }

    @Test
    void aNoMatchTransitsTheMemberReferenceIdentical() throws Exception {
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1, "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}");

        Payload out = maskedMember(masked(mask("$.no.such.path", "\"000\"")), member);

        Assertions.assertThat(out).isSameAs(member);
    }

    @Test
    void anIntegerReplacementSplicesVerbatimIntoASchemaPinnedStringPosition() throws Exception {
        // the pinned {"type":"string"} extension of the schema document is never consulted — there is no
        // coercion and no type check; the replacement is spliced exactly as configured
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1, "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}");

        Payload out = maskedMember(masked(mask("$.card.number", "42")), member);

        Assertions.assertThat(unframedTree(out)).isEqualTo(
                json("{\"card\": {\"number\": 42, \"cvv\": \"999\"}}"));
    }

    @Test
    void anExplicitNullLiteralSplicesJsonNullIntoARequiredPosition() throws Exception {
        registry.register(1, CARD_SCHEMA);
        Payload member = resolvedMember(1, "{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}");

        Payload out = maskedMember(masked(mask("$.card.number", MAPPER.nullNode())), member);

        Assertions.assertThat(unframedTree(out)).isEqualTo(
                json("{\"card\": {\"number\": null, \"cvv\": \"999\"}}"));
    }

    @Test
    void anUnframedSchemafulMemberIsMaskedWithoutAnyRegistryInPlay() throws Exception {
        // ReadJson behind a SchemaResolution with an inline schema produces exactly this: a bare tree
        // carrying the identity triple. No registry is named by the artifact; the step works regardless.
        Payload member = Payload.Tree.of(new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec(),
                json("{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}"), null,
                new ContentId(42), "JSON",
                SchemaEntry.of(new ContentId(42), "JSON", Map.of(), Map.of()));

        Payload out = maskedMember(masked(mask("$.card.number", "\"0000-0000-0000-0000\"")), member);

        Assertions.assertThat(((ContentId) out.schemaId()).value()).isEqualTo(42);
        Assertions.assertThat(out.framing()).isNull();
        ByteBuffer outBytes = out.bytes();
        byte[] body = new byte[outBytes.remaining()];
        outBytes.get(body);
        Assertions.assertThat(MAPPER.readTree(body)).isEqualTo(
                json("{\"card\": {\"number\": \"0000-0000-0000-0000\", \"cvv\": \"999\"}}"));
    }

    @Test
    void aFramedMemberWhoseCarryIsIncoherentFailsPermanently() {
        registry.register(1, CARD_SCHEMA);
        SchemaEntry foreignId = SchemaEntry.of(new ContentId(999), "JSON", Map.of(), Map.of());
        Payload member = Payload.Tree.of(new ConfluentJsonCodec(1), json("{\"card\": {\"number\": \"x\", \"cvv\": \"y\"}}"),
                null, new ContentId(1), "JSON", foreignId);

        try {
            outcome(masked(mask("$.card.number", "\"000\"")), member);
            Assertions.fail("expected the member to fail permanently");
        }
        catch (Exception e) {
            Throwable t = unwrap(e);
            Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(t.getMessage()).contains("incoherent");
        }
    }
}
