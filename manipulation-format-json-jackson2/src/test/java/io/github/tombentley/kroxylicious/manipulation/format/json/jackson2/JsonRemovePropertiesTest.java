/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonRemovePropertiesTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final JsonCodec codec = new JsonCodec();

    private static PayloadTransform configure(String... remove) {
        JsonRemoveProperties plugin = new JsonRemoveProperties();
        return plugin.configure(new JsonRemoveProperties.Config(List.of(remove)), initContext());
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

    private static Throwable failureOf(CompletionStage<Payload> stage) {
        try {
            stage.toCompletableFuture().join();
        }
        catch (CompletionException e) {
            return e.getCause() != null ? e.getCause() : e;
        }
        throw new AssertionError("expected the stage to complete exceptionally");
    }

    private JsonNode readBack(Payload payload) {
        return PayloadContext.simple().read(payload, codec);
    }

    @Test
    void nestedPropertyIsRemoved() {
        Payload result = configure("$.card.cvv").apply(
                bytesOf("{\"card\":{\"number\":\"4111111111111111\",\"cvv\":\"123\",\"meta\":{\"cvv\":\"keep\"}}}"),
                PayloadContext.simple()).toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").has("cvv")).isFalse();
        assertThat(tree.get("card").get("number").asText()).isEqualTo("4111111111111111");
        assertThat(tree.get("card").get("meta").get("cvv").asText()).isEqualTo("keep");
    }

    @Test
    void propertiesInsideArraysAreRemoved() {
        Payload result = configure("$.orders[*].cvv").apply(
                bytesOf("{\"orders\":[{\"id\":1,\"cvv\":\"a\"},{\"id\":2},\"not-an-object\",{\"id\":3,\"cvv\":\"b\"}]}"),
                PayloadContext.simple()).toCompletableFuture().join();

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
        Payload result = configure("$.orders[1]").apply(
                bytesOf("{\"orders\":[{\"id\":1},{\"id\":2}]}"),
                PayloadContext.simple()).toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("orders").size()).isEqualTo(1);
        assertThat(tree.get("orders").get(0).get("id").asInt()).isEqualTo(1);
    }

    @Test
    void multiplePathsAreAllApplied() {
        Payload result = configure("$.a", "$.b", "$.c.d").apply(
                bytesOf("{\"a\":1,\"b\":2,\"c\":{\"d\":3,\"e\":4}}"),
                PayloadContext.simple()).toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.has("a")).isFalse();
        assertThat(tree.has("b")).isFalse();
        assertThat(tree.get("c").has("d")).isFalse();
        assertThat(tree.get("c").get("e").asInt()).isEqualTo(4);
    }

    @Test
    void missingLeafIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":{\"b\":1}}");

        Payload result = configure("$.a.missing.deep").apply(member, PayloadContext.simple())
                .toCompletableFuture().join();

        assertThat(result).isSameAs(member);
    }

    @Test
    void missingTreeLeafIsANoOpAndReturnUnchanged() {
        PayloadContext context = PayloadContext.simple();
        ObjectNode tree = MAPPER.createObjectNode();
        tree.put("a", 1);
        Payload member = context.write(codec, tree);

        Payload result = configure("$.nope").apply(member, context).toCompletableFuture().join();

        assertThat(result).isSameAs(member);
    }

    @Test
    void missingRootPropertyIsANoOp() {
        Payload member = bytesOf("{\"a\":1}");

        Payload result = configure("$.unrelated").apply(member, PayloadContext.simple()).toCompletableFuture().join();

        assertThat(result).isSameAs(member);
    }

    @Test
    void nullValuedPropertyIsRemoved() {
        Payload result = configure("$.opt").apply(
                bytesOf("{\"opt\":null,\"keep\":true}"), PayloadContext.simple()).toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.has("opt")).isFalse();
        assertThat(tree.get("keep").asBoolean()).isTrue();
    }

    @Test
    void structuralMismatchIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"card\":\"a-string\"}");

        Payload result = configure("$.card.cvv").apply(member, PayloadContext.simple())
                .toCompletableFuture().join();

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

        Payload result = configure("$.absent").apply(member, PayloadContext.simple()).toCompletableFuture().join();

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

        Payload result = configure("$.absent").apply(member, tracking).toCompletableFuture().join();

        assertThat(result).isSameAs(member);
        assertThat(tracking.reused).isEqualTo(1);
        assertThat(tracking.parsed).isEqualTo(0);
    }

    @Test
    void carriedTreeIsReusedWithoutMarshallingOnChange() {
        JsonNode carried = MAPPER.createObjectNode().put("cvv", "123").put("keep", "me");
        ReadTrackingContext tracking = new ReadTrackingContext(carried);
        PayloadContext simple = PayloadContext.simple();
        Payload member = simple.write(codec, carried);

        Payload result = configure("$.cvv").apply(member, tracking).toCompletableFuture().join();

        assertThat(result).isNotSameAs(member);
        assertThat(tracking.reused).isEqualTo(1);
        assertThat(tracking.parsed).isEqualTo(0);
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

        Payload result = configure("$.items[*].token").apply(bytesOf(json.toString()), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        for (JsonNode item : tree.get("items")) {
            assertThat(item.has("token")).isFalse();
            assertThat(item.has("id")).isTrue();
        }
    }

    @Test
    void nullRemoveListIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(null), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("remove must be configured");
    }

    @Test
    void emptyRemoveListIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of()), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one JSONPath");
    }

    @Test
    void blankRemoveEntryIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of(" ")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must not be blank");
    }

    @Test
    void nullRemoveEntryIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();
        List<String> entries = new java.util.ArrayList<>();
        entries.add(null);

        assertThatThrownBy(() -> new JsonRemoveProperties.Config(entries))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must not be null");
    }

    @Test
    void nonDocumentPathIsRejected() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of("card.cvv")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("must start with '$'");
    }

    @Test
    void invalidJsonPathIsRejectedWithTheEntryNamed() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of("$.[")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.[");
    }

    @Test
    void multipleArrayIndicesFromSiblingPathsRemoveTheIntendedElements() {
        // remove $.a[0] then $.a[1]: both refer to the original document — sibling paths never observe each other's splices
        Payload result = configure("$.a[0]", "$.a[1]").apply(bytesOf("{\"a\":[1,2,3]}"), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("a")).hasSize(1);
        assertThat(tree.get("a").get(0).asInt()).isEqualTo(3);
    }

    @Test
    void negativeArrayIndexIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of("$.a[-1]")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.a[-1]");
    }

    @Test
    void negativeSliceBoundIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of("$.a[-3:-1]")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("$.a[-3:-1]");
    }

    @Test
    void wholeDocumentPathIsRejectedAtStartup() {
        JsonRemoveProperties plugin = new JsonRemoveProperties();

        assertThatThrownBy(() -> plugin.configure(new JsonRemoveProperties.Config(List.of("$")), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("'$'");
    }

    @Test
    void unionOfIndicesRemovesExactlyThoseSlots() {
        Payload result = configure("$.a[0,2]").apply(bytesOf("{\"a\":[1,2,3,4]}"), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("a").toString()).isEqualTo("[2,4]");
    }

    @Test
    void positiveSliceRemovesExactlyThoseSlots() {
        Payload result = configure("$.a[1:3]").apply(bytesOf("{\"a\":[10,20,30,40]}"), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("a").toString()).isEqualTo("[10,40]");
    }

    @Test
    void outOfRangeIndexIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":[1,2,3]}");

        Payload result = configure("$.a[5]").apply(member, PayloadContext.simple())
                .toCompletableFuture().join();

        assertThat(result).isSameAs(member);
    }

    @Test
    void removingOneScalarDoesNotRemoveAnIdenticallyValuedSibling() {
        // the tree nodes are value-equal; removal is positional, not by equals()
        Payload result = configure("$.card.cvv").apply(
                bytesOf("{\"card\":{\"cvv\":123},\"other\":123}"), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").has("cvv")).isFalse();
        assertThat(tree.get("other").asInt()).isEqualTo(123);
    }

    @Test
    void removingArrayElementsFromWildcardMatchesSplicesExactlyThoseElements() {
        Payload result = configure("$.a[*]").apply(bytesOf("{\"a\":[1,2,3]}"), PayloadContext.simple())
                .toCompletableFuture().join();

        JsonNode tree = readBack(result);
        assertThat(tree.get("a")).isEmpty();
    }
}

/**
 * A payload context that counts how often {@code read} re-used the carried tree versus re-parsed it. Used to
 * prove the no-change path performs zero marshalling. Not thread-safe; test use only.
 */
final class ReadTrackingContext implements PayloadContext {

    private final PayloadContext delegate = PayloadContext.simple();
    private final Object carriedTree;
    int reused;
    int parsed;

    ReadTrackingContext(Object carriedTree) {
        this.carriedTree = carriedTree;
    }

    @Override
    public <T> T read(Payload payload, PayloadCodec<T> codec) {
        T tree = delegate.read(payload, codec);
        if (tree == carriedTree) {
            reused++;
        }
        else {
            parsed++;
        }
        return tree;
    }

    @Override
    public <T> Payload write(PayloadCodec<T> codec, T tree) {
        return delegate.write(codec, tree);
    }
}
