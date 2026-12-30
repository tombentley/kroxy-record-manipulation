/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.removeproperties;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ReadTrackingContext;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRemovePropertiesConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonRemovePropertiesTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final JsonCodec codec = new JsonCodec();

    private static PayloadTransform configure(String... remove) {
        JsonRemoveProperties plugin = new JsonRemoveProperties();
        return plugin.configure(new JsonRemovePropertiesConfig(List.of(remove)), initContext());
    }

    private static PayloadInitializationContext initContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new UnsupportedOperationException("no plugins available in unit tests");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new UnsupportedOperationException("no services available in unit tests");
            }
        };
    }

    private static Payload bytesOf(String json) {
        return Payload.ofBytes(utf8(json));
    }

    private static ByteBuffer utf8(String json) {
        return ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8));
    }

    private static Throwable failureOf(CompletionStage<Result<Payload>> stage) {
        try {
            stage.toCompletableFuture().join();
        }
        catch (CompletionException e) {
            return e.getCause() != null ? e.getCause() : e;
        }
        throw new AssertionError("expected the stage to complete exceptionally");
    }

    private static Payload payloadOf(CompletionStage<Result<Payload>> stage) {
        Result<Payload> result = stage.toCompletableFuture().join();
        assertThat(result).isInstanceOf(Result.Value.class);
        return ((Result.Value<Payload>) result).root();
    }

    private JsonNode readBack(Payload payload) {
        return PayloadContext.simple().read(payload, codec);
    }

    @Test
    void nestedPropertyIsRemoved() {
        Payload result = payloadOf(configure("$.card.cvv").apply(
                bytesOf("{\"card\":{\"number\":\"4111111111111111\",\"cvv\":\"123\",\"meta\":{\"cvv\":\"keep\"}}}"),
                PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").has("cvv")).isFalse();
        assertThat(tree.get("card").get("number").asText()).isEqualTo("4111111111111111");
        assertThat(tree.get("card").get("meta").get("cvv").asText()).isEqualTo("keep");
    }

    @Test
    void propertiesInsideArraysAreRemoved() {
        Payload result = payloadOf(configure("$.orders[*].cvv").apply(
                bytesOf("{\"orders\":[{\"id\":1,\"cvv\":\"a\"},{\"id\":2},\"not-an-object\",{\"id\":3,\"cvv\":\"b\"}]}"),
                PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("orders").get(0).has("cvv")).isFalse();
        assertThat(tree.get("orders").get(0).get("id").asInt()).isEqualTo(1);
        assertThat(tree.get("orders").get(1).has("cvv")).isFalse();
        assertThat(tree.get("orders").get(2).asText()).isEqualTo("not-an-object");
        assertThat(tree.get("orders").get(3).has("cvv")).isFalse();
        assertThat(tree.get("orders").get(3).get("id").asInt()).isEqualTo(3);
    }

    @Test
    void definiteArrayIndexIsRemoved() {
        Payload result = payloadOf(configure("$.orders[1]").apply(
                bytesOf("{\"orders\":[{\"id\":1},{\"id\":2}]}"),
                PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("orders").size()).isEqualTo(1);
        assertThat(tree.get("orders").get(0).get("id").asInt()).isEqualTo(1);
    }

    @Test
    void multiplePathsAreAllApplied() {
        Payload result = payloadOf(configure("$.a", "$.b", "$.c.d").apply(
                bytesOf("{\"a\":1,\"b\":2,\"c\":{\"d\":3,\"e\":4}}"),
                PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.has("a")).isFalse();
        assertThat(tree.has("b")).isFalse();
        assertThat(tree.get("c").has("d")).isFalse();
        assertThat(tree.get("c").get("e").asInt()).isEqualTo(4);
    }

    @Test
    void missingLeafIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":{\"b\":1}}");

        Payload result = payloadOf(configure("$.a.missing.deep").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void missingTreeLeafIsANoOpAndReturnUnchanged() {
        PayloadContext context = PayloadContext.simple();
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("a", 1);
        Payload member = context.write(codec, tree);

        Payload result = payloadOf(configure("$.nope").apply(member, context));

        assertThat(result).isSameAs(member);
    }

    @Test
    void missingRootPropertyIsANoOp() {
        Payload member = bytesOf("{\"a\":1}");

        Payload result = payloadOf(configure("$.unrelated").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void nullValuedPropertyIsRemoved() {
        Payload result = payloadOf(configure("$.opt").apply(
                bytesOf("{\"opt\":null,\"keep\":true}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.has("opt")).isFalse();
        assertThat(tree.get("keep").asBoolean()).isTrue();
    }

    @Test
    void structuralMismatchIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"card\":\"a-string\"}");

        Payload result = payloadOf(configure("$.card.cvv").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void nonJsonPayloadFailsWithALegibleMessage() {
        Throwable cause = failureOf(configure("$.card.cvv").apply(
                Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1, 2, 3 })), PayloadContext.simple()));

        assertThat(cause).isInstanceOf(IllegalArgumentException.class);
        assertThat(String.valueOf(cause.getMessage())).contains("payload is not JSON");
    }

    @Test
    void noOpLeavesTheOriginalWireBytesUntouched() {
        byte[] original = "{\"untouched\":\"bytes\"}".getBytes(StandardCharsets.UTF_8);
        Payload member = Payload.ofBytes(ByteBuffer.wrap(original));

        Payload result = payloadOf(configure("$.absent").apply(member, PayloadContext.simple()));

        ByteBuffer resultBytes = result.bytes();
        byte[] out = new byte[resultBytes.remaining()];
        resultBytes.get(out);
        assertThat(out).isEqualTo(original);
    }

    @Test
    void carriedTreeIsReusedWithoutMarshallingOnNoOp() {
        JsonNode carried = MAPPER.createObjectNode().put("untouched", "tree");
        ReadTrackingContext tracking = new ReadTrackingContext(carried);
        PayloadContext simple = PayloadContext.simple();
        Payload member = simple.write(codec, carried);

        Payload result = payloadOf(configure("$.absent").apply(member, tracking));

        assertThat(result).isSameAs(member);
        // the carried tree is reached through Payload#tree() — the tracking context is never consulted
        assertThat(tracking.reused).isZero();
        assertThat(tracking.parsed).isZero();
    }

    @Test
    void carriedTreeIsReusedWithoutMarshallingOnChange() {
        JsonNode carried = MAPPER.createObjectNode().put("cvv", "123").put("keep", "me");
        ReadTrackingContext tracking = new ReadTrackingContext(carried);
        PayloadContext simple = PayloadContext.simple();
        Payload member = simple.write(codec, carried);

        Payload result = payloadOf(configure("$.cvv").apply(member, tracking));

        assertThat(result).isNotSameAs(member);
        // the carried tree is reached through Payload#tree() — the tracking context is never consulted
        assertThat(tracking.reused).isZero();
        assertThat(tracking.parsed).isZero();
        JsonNode tree = readBack(result);
        assertThat(tree.has("cvv")).isFalse();
        assertThat(tree.get("keep").asText()).isEqualTo("me");
        // the tree the plugin received must not have been edited in place
        assertThat(carried.get("cvv").asText()).isEqualTo("123");
    }

    @Test
    void bigDocumentIsProcessed() {
        StringBuilder json = new StringBuilder("{\"items\":[");
        for (int i = 0; i < 5_000; i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"id\":").append(i).append(",\"token\":\"secret-").append(i).append("\"}");
        }
        json.append("]}");

        Payload result = payloadOf(configure("$.items[*].token").apply(bytesOf(json.toString()), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        for (JsonNode item : tree.get("items")) {
            assertThat(item.has("token")).isFalse();
            assertThat(item.has("id")).isTrue();
        }
    }

    @Test
    void nullRemoveListIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(null), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("remove must be configured");
    }

    @Test
    void emptyRemoveListIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of()), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one JSONPath");
    }

    @Test
    void blankRemoveEntryIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of(" ")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must not be blank");
    }

    @Test
    void nullRemoveEntryIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();
        List<String> entries = new java.util.ArrayList<>();
        entries.add(null);

        assertThatThrownBy(() -> new JsonRemovePropertiesConfig(entries))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must not be null");
    }

    @Test
    void nonDocumentPathIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of("card.cvv")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must start with '$'");
    }

    @Test
    void invalidJsonPathIsRejectedWithTheEntryNamed() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of("$.[")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.[");
    }

    @Test
    void multipleArrayIndicesFromSiblingPathsRemoveTheIntendedElements() {
        // remove $.a[0] then $.a[1]: both refer to the original document — sibling paths never observe each other's splices
        Payload result = payloadOf(configure("$.a[0]", "$.a[1]").apply(bytesOf("{\"a\":[1,2,3]}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("a")).hasSize(1);
        assertThat(tree.get("a").get(0).asInt()).isEqualTo(3);
    }

    @Test
    void negativeArrayIndexIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of("$.a[-1]")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.a[-1]");
    }

    @Test
    void negativeSliceBoundIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of("$.a[-3:-1]")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.a[-3:-1]");
    }

    @Test
    void wholeDocumentPathIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemovePropertiesConfig(List.of("$")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("'$'");
    }

    @Test
    void unionOfIndicesRemovesExactlyThoseSlots() {
        Payload result = payloadOf(configure("$.a[0,2]").apply(bytesOf("{\"a\":[1,2,3,4]}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("a").toString()).isEqualTo("[2,4]");
    }

    @Test
    void positiveSliceRemovesExactlyThoseSlots() {
        Payload result = payloadOf(configure("$.a[1:3]").apply(bytesOf("{\"a\":[10,20,30,40]}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("a").toString()).isEqualTo("[10,40]");
    }

    @Test
    void outOfRangeIndexIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":[1,2,3]}");

        Payload result = payloadOf(configure("$.a[5]").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void removingOneScalarDoesNotRemoveAnIdenticallyValuedSibling() {
        // the tree nodes are value-equal; removal is positional, not by equals()
        Payload result = payloadOf(configure("$.card.cvv").apply(
                bytesOf("{\"card\":{\"cvv\":123},\"other\":123}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").has("cvv")).isFalse();
        assertThat(tree.get("other").asInt()).isEqualTo(123);
    }

    @Test
    void removingArrayElementsFromWildcardMatchesSplicesExactlyThoseElements() {
        Payload result = payloadOf(configure("$.a[*]").apply(bytesOf("{\"a\":[1,2,3]}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("a")).isEmpty();
    }

    // ── framed members: an edit must re-emit the framing with the carried identity ──

    private static final io.github.tombentley.kroxylicious.manipulation.core.payload.FileSchemaId FILE_ID = new io.github.tombentley.kroxylicious.manipulation.core.payload.FileSchemaId(
            "JSON", "ab".repeat(32));

    private static io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry jsonEntry(
                                                                                                    io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId id) {
        Object artifact = new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler()
                .compile(id, "{\"type\":\"object\"}");
        return io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry.of(
                id, "JSON",
                Map.of(io.github.tombentley.kroxylicious.manipulation.core.schema.TreeType.Jackson2.INSTANCE, artifact),
                Map.of());
    }

    /** Builds a framed member by reading it the way the pipeline does: the identity rides the tree. */
    private static Payload readFramed(long id, String document) {
        io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId schemaId = new io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId(
                (int) id);
        io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry entry = jsonEntry(schemaId);
        byte[] body = document.getBytes(StandardCharsets.UTF_8);
        byte[] member = frame(id, body);
        Payload.SchemaTagged tagged = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                ByteBuffer.wrap(body), ByteBuffer.wrap(member), null);
        Result<Payload> result = new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ReadJson()
                .configure(new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.ReadJsonConfig(null, null),
                        initContext())
                .apply(tagged, PayloadContext.simple()).toCompletableFuture().join();
        return ((Result.Value<Payload>) result).root();
    }

    private static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    private static byte[] copyOf(Payload payload) {
        ByteBuffer dup = payload.bytes().duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    @Test
    void editingAFramedMemberReEmitsTheFramingWithTheCarriedIdentity() {
        Payload member = readFramed(42, "{\"cvv\":\"123\",\"keep\":\"me\"}");

        Payload result = payloadOf(configure("$.cvv").apply(member, PayloadContext.simple()));

        byte[] framed = copyOf(result);
        assertThat(framed[0]).as("the confluent magic byte is back at the boundary").isEqualTo((byte) 0x00);
        assertThat(ByteBuffer.wrap(framed).getInt(1)).isEqualTo(42);
        byte[] body = java.util.Arrays.copyOfRange(framed, 5, framed.length);
        assertThatCode(() -> MAPPER.readTree(body)).doesNotThrowAnyException();
        // the identity triple rides the rewritten tree verbatim
        assertThat(result.schemaId()).isEqualTo(member.schemaId());
        assertThat(result.rawSchemaType()).isEqualTo("JSON");
        assertThat(result.resolvedSchema()).isSameAs(member.resolvedSchema());
        // the edited tree is reachable through the carried codec without a parse
        JsonNode tree = PayloadContext.simple().read(result, codec);
        assertThat(tree.has("cvv")).isFalse();
        assertThat(tree.get("keep").asText()).isEqualTo("me");
    }

    @Test
    void editingAnUnframedMemberKeepsItsFileModeIdentity() {
        io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry entry = jsonEntry(FILE_ID);
        ObjectNode carried = MAPPER.createObjectNode().put("cvv", "123").put("keep", "me");
        Payload member = Payload.Tree.of(codec, carried, null, FILE_ID, "JSON", entry);

        Payload result = payloadOf(configure("$.cvv").apply(member, PayloadContext.simple()));

        assertThat(result.schemaId()).isEqualTo(FILE_ID);
        assertThat(result.rawSchemaType()).isEqualTo("JSON");
        assertThat(result.resolvedSchema()).isSameAs(entry);
        // bytes are bare JSON — parseable with no framing anywhere
        assertThatCode(() -> MAPPER.readTree(copyOf(result))).doesNotThrowAnyException();
    }

    @Test
    void editingANonJsonTreeFailsNamingTheRawType() {
        ObjectNode carried = MAPPER.createObjectNode().put("cvv", "123");
        Payload member = Payload.Tree.of(codec, carried, null,
                new io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId(7), "AVRO", null);

        Throwable t = failureOf(configure("$.cvv").apply(member, PayloadContext.simple()));

        assertThat(t).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException.class);
        assertThat(t.getMessage()).contains("AVRO");
    }
}
