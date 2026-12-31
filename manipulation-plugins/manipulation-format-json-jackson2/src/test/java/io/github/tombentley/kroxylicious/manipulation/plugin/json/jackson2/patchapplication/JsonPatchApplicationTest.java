/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ReadTrackingContext;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonPatchApplicationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonPatchApplicationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final JsonCodec codec = new JsonCodec();

    private static PayloadTransform configure(String patchJson) {
        final JsonNode patch;
        try {
            patch = MAPPER.readTree(patchJson);
        }
        catch (Exception e) {
            throw new IllegalStateException("test patch does not parse: " + patchJson, e);
        }
        JsonPatchApplication plugin = new JsonPatchApplication();
        return plugin.configure(new JsonPatchApplicationConfig(patch), initContext());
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

    // ---- apply behaviour ----

    @Test
    void replaceNestedProperty() {
        Payload result = payloadOf(configure("[{\"op\":\"replace\",\"path\":\"/card/cvv\",\"value\":\"***\"}]").apply(
                bytesOf("{\"card\":{\"number\":\"4111\",\"cvv\":\"123\"}}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").get("cvv").asText()).isEqualTo("***");
        assertThat(tree.get("card").get("number").asText()).isEqualTo("4111");
    }

    @Test
    void addPropertyAndAddToArrayEnd() {
        Payload result = payloadOf(configure(
                "[{\"op\":\"add\",\"path\":\"/meta\",\"value\":{\"masked\":true}},{\"op\":\"add\",\"path\":\"/tags/-\",\"value\":\"new\"}]")
                .apply(bytesOf("{\"tags\":[\"a\"]}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("meta").get("masked").asBoolean()).isTrue();
        assertThat(tree.get("tags")).extracting(JsonNode::asText).containsExactly("a", "new");
    }

    @Test
    void addToArrayAtIndex() {
        Payload result = payloadOf(configure("[{\"op\":\"add\",\"path\":\"/1\",\"value\":9}]").apply(
                bytesOf("[1,2]"), PayloadContext.simple()));

        assertThat(readBack(result)).extracting(JsonNode::asInt).containsExactly(1, 9, 2);
    }

    @Test
    void removeProperty() {
        Payload result = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/card/cvv\"}]").apply(
                bytesOf("{\"card\":{\"number\":\"4111\",\"cvv\":\"123\"}}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.get("card").has("cvv")).isFalse();
        assertThat(tree.get("card").get("number").asText()).isEqualTo("4111");
    }

    @Test
    void removeOfMissingPropertyIsANoOpAndKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":1}");

        Payload result = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/nope\"}]").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void moveAndCopy() {
        Payload result = payloadOf(configure(
                "[{\"op\":\"copy\",\"from\":\"/a\",\"path\":\"/b\"},{\"op\":\"move\",\"from\":\"/a\",\"path\":\"/c\"}]")
                .apply(bytesOf("{\"a\":{\"nested\":true}}"), PayloadContext.simple()));

        JsonNode tree = readBack(result);
        assertThat(tree.has("a")).isFalse();
        assertThat(tree.get("b").get("nested").asBoolean()).isTrue();
        assertThat(tree.get("c").get("nested").asBoolean()).isTrue();
    }

    @Test
    void multiOpPatchAppliesInOrder() {
        // the second operation's target only exists once the first has run
        Payload result = payloadOf(configure("[{\"op\":\"add\",\"path\":\"/a\",\"value\":{\"b\":0}},{\"op\":\"replace\",\"path\":\"/a/b\",\"value\":1}]")
                .apply(bytesOf("{}"), PayloadContext.simple()));

        assertThat(readBack(result).get("a").get("b").asInt()).isEqualTo(1);
    }

    @Test
    void wholeDocumentPointerAddressesTheDocumentRoot() {
        Payload result = payloadOf(configure("[{\"op\":\"replace\",\"path\":\"\",\"value\":[1,2]}]").apply(
                bytesOf("{\"a\":1}"), PayloadContext.simple()));

        assertThat(readBack(result)).extracting(JsonNode::asInt).containsExactly(1, 2);
    }

    @Test
    void pointerEscapesAreDecoded() {
        Payload result = payloadOf(configure("[{\"op\":\"replace\",\"path\":\"/a~1b/c~0d\",\"value\":\"hit\"}]").apply(
                bytesOf("{\"a/b\":{\"c~d\":\"miss\"}}"), PayloadContext.simple()));

        assertThat(readBack(result).get("a/b").get("c~d").asText()).isEqualTo("hit");
    }

    @Test
    void testOperationPassesWhenTheValueMatches() {
        Payload member = bytesOf("{\"card\":{\"last4\":\"1111\"}}");

        Payload result = payloadOf(configure("[{\"op\":\"test\",\"path\":\"/card/last4\",\"value\":\"1111\"}]")
                .apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void testOperationOnAnObjectMatchesStructuralEquality() {
        Payload result = payloadOf(configure("[{\"op\":\"test\",\"path\":\"/a\",\"value\":{\"b\":[1,2]}}]").apply(
                bytesOf("{\"a\":{\"b\":[1,2]}}"), PayloadContext.simple()));

        assertThat(result).isNotNull();
    }

    @Test
    void testOperationFailsTheStepWhenTheValueDoesNotMatch() {
        Throwable cause = failureOf(configure("[{\"op\":\"test\",\"path\":\"/a\",\"value\":2}]").apply(
                bytesOf("{\"a\":1}"), PayloadContext.simple()));

        assertThat(cause).isInstanceOf(IllegalArgumentException.class);
        assertThat(String.valueOf(cause.getMessage())).startsWith("payload could not be patched");
        assertThat(String.valueOf(cause.getMessage())).contains("/a");
    }

    @Test
    void replaceOfAMissingMemberFailsTheStep() {
        // RFC 6902 replace requires the target to exist; a missing member fails the step rather than being
        // silently added, and the record fails under the configured onError policy
        Throwable cause = failureOf(configure("[{\"op\":\"replace\",\"path\":\"/b\",\"value\":2}]").apply(
                bytesOf("{\"a\":1}"), PayloadContext.simple()));

        assertThat(cause).isInstanceOf(IllegalArgumentException.class);
        assertThat(String.valueOf(cause.getMessage())).startsWith("payload could not be patched");
    }

    @Test
    void addThroughAMissingParentFailsTheStep() {
        Throwable cause = failureOf(configure("[{\"op\":\"add\",\"path\":\"/nope/x\",\"value\":1}]").apply(
                bytesOf("{\"a\":1}"), PayloadContext.simple()));

        assertThat(String.valueOf(cause.getMessage())).startsWith("payload could not be patched");
    }

    @Test
    void netZeroPatchKeepsThePayloadReferenceIdentical() {
        Payload member = bytesOf("{\"a\":1}");

        Payload result = payloadOf(configure("[{\"op\":\"replace\",\"path\":\"/a\",\"value\":1}]")
                .apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void emptyPatchIsANoOp() {
        Payload member = bytesOf("{\"a\":1}");

        Payload result = payloadOf(configure("[]").apply(member, PayloadContext.simple()));

        assertThat(result).isSameAs(member);
    }

    @Test
    void nonJsonPayloadFailsWithALegibleMessage() {
        Throwable cause = failureOf(configure("[{\"op\":\"replace\",\"path\":\"/a\",\"value\":1}]").apply(
                Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1, 2, 3 })), PayloadContext.simple()));

        assertThat(cause).isInstanceOf(IllegalArgumentException.class);
        assertThat(String.valueOf(cause.getMessage())).contains("payload is not JSON");
    }

    @Test
    void carriedTreeIsReusedWithoutMarshallingAndNeverMutatedInPlace() {
        ObjectNode carried = MAPPER.createObjectNode();
        carried.set("keep", MAPPER.getNodeFactory().textNode("me"));
        carried.put("cvv", "123");
        ReadTrackingContext tracking = new ReadTrackingContext(carried);
        PayloadContext simple = PayloadContext.simple();
        Payload member = simple.write(codec, carried);

        Payload result = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]").apply(member, tracking));

        assertThat(result).isNotSameAs(member);
        // the carried tree is reached through Payload#tree() — the tracking context is never consulted
        assertThat(tracking.reused).isZero();
        assertThat(tracking.parsed).isZero();
        // the tree the plugin received must not have been edited in place
        assertThat(carried.get("cvv").asText()).isEqualTo("123");
        assertThat(readBack(result).has("cvv")).isFalse();
        assertThat(readBack(result).get("keep").asText()).isEqualTo("me");
    }

    @Test
    void boundConfigTreeIsAPrivateSnapshot() {
        // mutating the tree the configuration was bound from must not affect the configured transform
        ArrayNode patch = JsonNodeFactory.instance.arrayNode();
        ObjectNode op = patch.addObject();
        op.put("op", "replace");
        op.put("path", "/a");
        op.put("value", "before");
        JsonPatchApplicationConfig config = new JsonPatchApplicationConfig(patch);
        PayloadTransform transform = new JsonPatchApplication().configure(config, initContext());

        // mutate the original bound tree in place
        ((ObjectNode) patch.get(0)).put("value", "after");
        // and mutate the snapshot the configuration retains in place — the transform must be insulated from both
        ((ObjectNode) config.patch().get(0)).put("value", "after");

        Payload result = payloadOf(transform.apply(bytesOf("{\"a\":\"before\"}"), PayloadContext.simple()));
        assertThat(readBack(result).get("a").asText()).isEqualTo("before");
    }

    // ---- configuration validation ----

    @Test
    void nullPatchIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(null), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch must be configured");
    }

    @Test
    void nonArrayPatchIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createObjectNode().put("op", "replace");

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch must be a JSON array of operations");
    }

    @Test
    void operationThatIsNotAnObjectIsRejectedWithItsIndex() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode().add(1).add(MAPPER.createObjectNode());

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch operation 0");
    }

    @Test
    void missingOpMemberIsRejectedWithItsIndex() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove").put("path", "/a"))
                .add(MAPPER.createObjectNode().put("path", "/b"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch operation 1")
                .hasMessageContaining("op");
    }

    @Test
    void nonTextOpMemberIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", 3).put("path", "/a").put("value", 1));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("non-text 'op' member");
    }

    @Test
    void unknownOpIsRejectedWithItsIndex() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "frobnicate").put("path", "/a"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch operation 0")
                .hasMessageContaining("frobnicate");
    }

    @Test
    void missingPathMemberIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("missing its 'path' member");
    }

    @Test
    void nonTextPathMemberIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove").put("path", 5));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("non-text 'path' member");
    }

    @Test
    void pathWithoutLeadingSlashIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove").put("path", "a/b"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("JSON Pointer");
    }

    @Test
    void pointerWithAnInvalidEscapeIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove").put("path", "/a~2b"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("~0")
                .hasMessageContaining("~1");
    }

    @Test
    void pointerWithABareTildeIsRejected() {
        // the escape-consuming library underneath leaks a StringIndexOutOfBoundsException for this input;
        // the plugin's own validation rejects it first with a legible message
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "remove").put("path", "/a~"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("~0");
    }

    @Test
    void moveWithoutFromIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "move").put("path", "/a"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("'from'");
    }

    @Test
    void copyWithAnInvalidFromPointerIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "copy").put("from", "a").put("path", "/b"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("'from'")
                .hasMessageContaining("JSON Pointer");
    }

    @Test
    void addWithoutValueIsRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "add").put("path", "/a"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("missing its 'value' member");
    }

    @Test
    void unrelatedExactDecimalsSurviveAPatch() {
        // an edit elsewhere in the document must not re-serialise unrelated numbers out of their exact decimal form
        Payload payload = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]").apply(
                bytesOf("{\"cvv\":\"secret\",\"amount\": 12345678901234567.89,\"flag\": 1e400}"), PayloadContext.simple()));

        JsonNode tree = readBack(payload);
        assertThat(tree.has("cvv")).isFalse();
        assertThat(tree.get("amount").decimalValue()).isEqualByComparingTo("12345678901234567.89");
        assertThat(tree.get("flag").decimalValue()).isEqualByComparingTo("1E+400");
    }

    @Test
    void testOperationAgainstAnExactDecimal() {
        // numbers in the patch are re-read through the same strict codec, so a decimal literal in a `test`
        // operation equals the identical literal in the payload, however the payload spells it
        Payload payload = payloadOf(configure("[{\"op\":\"test\",\"path\":\"/n\",\"value\":1e2}]").apply(
                bytesOf("{\"n\": 1e2}"), PayloadContext.simple()));

        JsonNode tree = readBack(payload);
        assertThat(tree.get("n").decimalValue()).isEqualByComparingTo("1E+2");
    }

    @Test
    void duplicateKeyPayloadFails() {
        Throwable cause = failureOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]").apply(
                bytesOf("{\"role\":\"admin\",\"role\":\"user\",\"cvv\":\"x\"}"), PayloadContext.simple()));

        assertThat(cause).isInstanceOf(IllegalArgumentException.class);
        assertThat(String.valueOf(cause.getMessage())).contains("Duplicate");
    }

    @Test
    void replaceAndTestWithoutValueAreRejected() {
        JsonPatchApplication plugin = new JsonPatchApplication();
        JsonNode patch = MAPPER.createArrayNode()
                .add(MAPPER.createObjectNode().put("op", "replace").put("path", "/a"))
                .add(MAPPER.createObjectNode().put("op", "test").put("path", "/b"));

        assertThatThrownBy(() -> plugin.configure(new JsonPatchApplicationConfig(patch), initContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("patch operation 0")
                .hasMessageContaining("missing its 'value' member");
    }

    @Test
    void testWithANullValueIsAccepted() {
        // 'value' is required for test, but JSON null is a legitimate expected value
        configure("[{\"op\":\"test\",\"path\":\"/a\",\"value\":null}]");
    }

    @Test
    void removeWithoutValueIsAccepted() {
        // 'value' is not part of the RFC 6902 remove operation; additional members are ignored
        configure("[{\"op\":\"remove\",\"path\":\"/a\"}]");
    }

    @Test
    void additionalMembersAreIgnored() {
        configure("[{\"op\":\"remove\",\"path\":\"/a\",\"value\":1,\"comment\":\"why\"}]");
    }

    @Test
    void wholeDocumentPointerIsAcceptedForPath() {
        configure("[{\"op\":\"replace\",\"path\":\"\",\"value\":[]}]");
    }

    // ── framed members: an edit must re-emit the framing with the carried identity ──

    private static final io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId FILE_ID = new io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId(
            "JSON", "ab".repeat(32));

    private static io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry jsonEntry(
                                                                                                   io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId id) {
        Object artifact = new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler()
                .compile(id, "{\"type\":\"object\"}");
        return io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry.of(
                id, "JSON",
                Map.of(io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType.Jackson2.INSTANCE, artifact),
                Map.of());
    }

    /** Builds a framed member by reading it the way the pipeline does: the identity rides the tree. */
    private static Payload readFramed(long id, String document) {
        io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId schemaId = new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(
                (int) id);
        io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry entry = jsonEntry(schemaId);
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

        Payload result = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]")
                .apply(member, PayloadContext.simple()));

        byte[] framed = copyOf(result);
        assertThat(framed[0]).as("the confluent magic byte is back at the boundary").isEqualTo((byte) 0x00);
        assertThat(ByteBuffer.wrap(framed).getInt(1)).isEqualTo(42);
        // the identity triple rides the rewritten tree verbatim
        assertThat(result.schemaId()).isEqualTo(member.schemaId());
        assertThat(result.rawSchemaType()).isEqualTo("JSON");
        assertThat(result.resolvedSchema()).isSameAs(member.resolvedSchema());
        JsonNode tree = PayloadContext.simple().read(result, codec);
        assertThat(tree.has("cvv")).isFalse();
        assertThat(tree.get("keep").asText()).isEqualTo("me");
    }

    @Test
    void editingAnUnframedMemberKeepsItsFileModeIdentity() {
        io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry entry = jsonEntry(FILE_ID);
        ObjectNode carried = MAPPER.createObjectNode().put("cvv", "123").put("keep", "me");
        Payload member = Payload.Tree.of(codec, carried, null, FILE_ID, "JSON", entry);

        Payload result = payloadOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]")
                .apply(member, PayloadContext.simple()));

        assertThat(result.schemaId()).isEqualTo(FILE_ID);
        assertThat(result.rawSchemaType()).isEqualTo("JSON");
        assertThat(result.resolvedSchema()).isSameAs(entry);
        assertThatCode(() -> MAPPER.readTree(copyOf(result))).doesNotThrowAnyException();
    }

    @Test
    void editingANonJsonTreeFailsNamingTheRawType() {
        ObjectNode carried = MAPPER.createObjectNode().put("cvv", "123");
        Payload member = Payload.Tree.of(codec, carried, null,
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(7), "AVRO", null);

        Throwable t = failureOf(configure("[{\"op\":\"remove\",\"path\":\"/cvv\"}]").apply(member, PayloadContext.simple()));

        assertThat(t).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException.class);
        assertThat(t.getMessage()).contains("AVRO");
    }
}
