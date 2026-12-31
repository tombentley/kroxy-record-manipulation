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
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;

/**
 * Schemaless-mode behaviour (a bare {@code Payload.Tree}, no identity anywhere), the configuration binding, the
 * walk semantics of the Tier-0 grammar and the failure case table. Framed members are exercised in
 * {@link JsonRedactionFramedTest}.
 */
class JsonRedactionTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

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

    private static JsonRedactionConfig config(JsonRedactionConfig.Mask... masks) {
        return new JsonRedactionConfig(List.of(masks));
    }

    private static PayloadTransform transform(JsonRedactionConfig.Mask... masks) {
        return new JsonRedaction().configure(config(masks), bareContext());
    }

    private static PayloadInitializationContext bareContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service named '" + instanceName + "' in this test");
            }
        };
    }

    /** A schemaless tree member, as {@code ReadJson} produces at the head of an unframed pipeline. */
    private static Payload member(JsonNode tree) {
        return Payload.Tree.of(new JsonCodec(), tree, null, null, null, null);
    }

    private static Payload member(String json) {
        return member(json(json));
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

    private static Throwable failure(PayloadTransform transform, Payload member) {
        try {
            Result<Payload> result = outcome(transform, member);
            Assertions.fail("expected the transform to fail, but it completed with " + result);
            throw new IllegalStateException();
        }
        catch (Exception e) {
            return unwrap(e);
        }
    }

    private static Payload masked(PayloadTransform transform, Payload member) throws Exception {
        Result<Payload> result = outcome(transform, member);
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        return ((Result.Value<Payload>) result).root();
    }

    private static JsonNode maskedTree(PayloadTransform transform, Payload member) throws Exception {
        Payload out = masked(transform, member);
        Assertions.assertThat(out).isInstanceOf(Payload.Tree.class);
        Object tree = ((Payload.Tree) out).tree();
        Assertions.assertThat(tree).isInstanceOf(JsonNode.class);
        return (JsonNode) tree;
    }

    private static JsonNode reparsed(Payload member) throws Exception {
        ByteBuffer bytes = member.bytes();
        byte[] body = new byte[bytes.remaining()];
        bytes.get(body);
        return MAPPER.readTree(body);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // configuration binding
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void missingMasksIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new JsonRedaction().configure(new JsonRedactionConfig(null), bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks");
    }

    @Test
    void emptyMasksIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new JsonRedaction().configure(new JsonRedactionConfig(List.of()), bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks")
                .hasMessageContaining("empty");
    }

    @Test
    void nullMaskEntryIsAStartupFailureAtBinding() {
        Assertions.assertThatThrownBy(() -> new JsonRedactionConfig(
                java.util.Arrays.asList(new JsonRedactionConfig.Mask("$.s", json("\"x\"")), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[1]");
    }

    @Test
    void blankPathIsAStartupFailureNamingTheEntry() {
        Assertions.assertThatThrownBy(() -> transform(mask("   ", "\"x\"")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[0].path");
    }

    @Test
    void uncompilablePathIsAStartupFailureNamingTheEntry() {
        Assertions.assertThatThrownBy(() -> transform(mask("$.[", "\"x\"")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[0].path")
                .hasMessageContaining("does not compile");
    }

    @Test
    void predicatePathOutsideTheTier0GrammarIsAStartupFailureNamingTheEntry() {
        Assertions.assertThatThrownBy(() -> transform(mask("$.a[?(@.b == 1)]", "\"x\"")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[0].path")
                .hasMessageContaining("does not compile");
    }

    @Test
    void missingWithIsAStartupFailureNamingTheEntry() {
        Assertions.assertThatThrownBy(() -> transform(new JsonRedactionConfig.Mask("$.s", null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[0]")
                .hasMessageContaining("with");
    }

    @Test
    void withExplicitNullBindsAsNullNodeAndIsAccepted() {
        // explicit YAML null is a present literal splicing JSON null — not an absent key
        Assertions.assertThatCode(() -> transform(mask("$.s", MAPPER.nullNode())))
                .doesNotThrowAnyException();
    }

    @Test
    void moreThan100EntriesWarnButDoNotFail() {
        JsonRedactionConfig.Mask[] masks = new JsonRedactionConfig.Mask[101];
        for (int i = 0; i < masks.length; i++) {
            masks[i] = mask("$.field" + i, "\"x\"");
        }
        Assertions.assertThatCode(() -> transform(masks)).doesNotThrowAnyException();
    }

    @Test
    void rootPathMasksTheWholeDatum() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$", "\"gone\"")), member("{\"a\": 1}"));

        Assertions.assertThat(tree.isTextual()).isTrue();
        Assertions.assertThat(tree.textValue()).isEqualTo("gone");
    }

    @Test
    void masksApplyInConfiguredOrderLastWriteWins() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.a", "\"first\""), mask("$.a", "\"second\"")),
                member("{\"a\": \"original\"}"));

        Assertions.assertThat(tree.get("a").textValue()).isEqualTo("second");
    }

    @Test
    void laterMaskSeesTheTreeEarlierMasksProduced() throws Exception {
        // order is observable: the second mask's walk happens against the first mask's output
        JsonNode tree = maskedTree(transform(mask("$.a", "{\"b\": \"from-first\"}"), mask("$.a.b", "\"from-second\"")),
                member("{\"a\": {\"b\": \"original\"}}"));

        Assertions.assertThat(tree.get("a").get("b").textValue()).isEqualTo("from-second");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // the walk
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void dotNameMasksANestedStringAndLeavesSiblingsUntouched() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.card.number", "\"0000-0000-0000-0000\"")),
                member("{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}"));

        Assertions.assertThat(tree.get("card").get("number").textValue()).isEqualTo("0000-0000-0000-0000");
        Assertions.assertThat(tree.get("card").get("cvv").textValue()).isEqualTo("999");
    }

    @Test
    void bracketQuotedNamesSelectMemberNames() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$['a/b']", "\"A\""), mask("$['c~d']", "\"B\"")),
                member("{\"a/b\": \"1\", \"c~d\": \"2\", \"e f\": \"3\"}"));

        Assertions.assertThat(tree.get("a/b").textValue()).isEqualTo("A");
        Assertions.assertThat(tree.get("c~d").textValue()).isEqualTo("B");
        Assertions.assertThat(tree.get("e f").textValue()).isEqualTo("3");
    }

    @Test
    void arrayIndexMasksThatElementOnly() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.items[1]", "\"masked\"")),
                member("{\"items\": [\"a\", \"b\", \"c\"]}"));

        Assertions.assertThat(tree.get("items").get(0).textValue()).isEqualTo("a");
        Assertions.assertThat(tree.get("items").get(1).textValue()).isEqualTo("masked");
        Assertions.assertThat(tree.get("items").get(2).textValue()).isEqualTo("c");
    }

    @Test
    void outOfBoundsIndexMatchesNothing() throws Exception {
        Payload original = member("{\"items\": [\"a\", \"b\"]}");
        PayloadTransform transform = transform(mask("$.items[5]", "\"x\""));

        Result<Payload> result = outcome(transform, original);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(original);
    }

    @Test
    void wildcardMasksEveryObjectMember() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.map.*", "\"X\"")),
                member("{\"map\": {\"a\": \"1\", \"b\": \"2\"}, \"map2\": {\"c\": \"3\"}}"));

        Assertions.assertThat(tree.get("map").get("a").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("map").get("b").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("map2").get("c").textValue()).isEqualTo("3");
    }

    @Test
    void wildcardMasksEveryArrayElement() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.items[*]", "\"X\"")),
                member("{\"items\": [\"a\", \"b\", 3]}"));

        Assertions.assertThat(tree.get("items").get(0).textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("items").get(1).textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("items").get(2).textValue()).isEqualTo("X");
    }

    @Test
    void wildcardMasksArrayItemMembers() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.items[*].b", "\"X\"")),
                member("{\"items\": [{\"b\": \"1\", \"keep\": \"k1\"}, {\"b\": \"2\", \"keep\": \"k2\"}]}"));

        Assertions.assertThat(tree.get("items").get(0).get("b").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("items").get(1).get("b").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("items").get(0).get("keep").textValue()).isEqualTo("k1");
        Assertions.assertThat(tree.get("items").get(1).get("keep").textValue()).isEqualTo("k2");
    }

    @Test
    void descendantNameMasksAtAnyDepth() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$..cvv", "\"000\"")),
                member("{\"card\": {\"cvv\": \"1\", \"sub\": {\"cvv\": \"2\"}},"
                        + " \"cvv\": \"3\", \"list\": [{\"cvv\": \"4\"}]}"));

        Assertions.assertThat(tree.get("card").get("cvv").textValue()).isEqualTo("000");
        Assertions.assertThat(tree.get("card").get("sub").get("cvv").textValue()).isEqualTo("000");
        Assertions.assertThat(tree.get("cvv").textValue()).isEqualTo("000");
        Assertions.assertThat(tree.get("list").get(0).get("cvv").textValue()).isEqualTo("000");
    }

    @Test
    void descendantWildcardMasksEveryPositionInAFlatDocument() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$..*", "\"X\"")),
                member("{\"a\": \"1\", \"b\": \"2\"}"));

        Assertions.assertThat(tree.get("a").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("b").textValue()).isEqualTo("X");
    }

    @Test
    void explicitNullPositionsArePositionsAndAbsentMembersAreNot() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.present", "\"X\"")),
                member("{\"present\": null, \"absent\": 1}"));

        Assertions.assertThat(tree.get("present").textValue()).isEqualTo("X");
        Assertions.assertThat(tree.get("absent").intValue()).isEqualTo(1);

        JsonNode array = maskedTree(transform(mask("$.a[0]", "\"X\"")),
                member("{\"a\": [null]}"));

        Assertions.assertThat(array.get("a").get(0).textValue()).isEqualTo("X");

        Payload noMatch = member("{\"b\": 1}");
        Result<Payload> result = outcome(transform(mask("$.absent", "\"X\"")), noMatch);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(noMatch);
    }

    @Test
    void aMatchBelowAPositionReplacedByTheSameWalkNeverLands() throws Exception {
        // the frontier is materialised before any match is delivered: replacing $.x detaches the subtree,
        // and the replacement below it (in the same walk, same program) lands in a detached node — invisible
        JsonNode tree = maskedTree(transform(mask("$..x", "\"000\"")),
                member("{\"x\": {\"x\": \"deep\"}, \"y\": \"keep\"}"));

        Assertions.assertThat(tree.get("x").textValue()).isEqualTo("000");
        Assertions.assertThat(tree.get("y").textValue()).isEqualTo("keep");
    }

    @Test
    void aMemberNestingDeeperThanTheWalkCapFailsPermanently() {
        ObjectNode root = MAPPER.createObjectNode();
        ObjectNode cursor = root;
        ObjectNode innermost = null;
        for (int i = 0; i < 1100; i++) {
            ObjectNode child = MAPPER.createObjectNode();
            cursor.set("n", child);
            cursor = child;
            innermost = child;
        }
        innermost.put("x", "keep");

        Throwable t = failure(transform(mask("$..x", "\"000\"")), member(root));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("1024");
    }

    @Test
    void failureMidWalkForwardsNothing() {
        ObjectNode root = MAPPER.createObjectNode();
        ObjectNode cursor = root;
        cursor.put("keep", "untouched");
        ObjectNode innermost = null;
        for (int i = 0; i < 1100; i++) {
            ObjectNode child = MAPPER.createObjectNode();
            cursor.set("n", child);
            cursor = child;
            innermost = child;
        }
        innermost.put("x", "deep");

        Throwable t = failure(transform(mask("$.keep", "\"masked\""), mask("$..x", "\"000\"")), member(root));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // transform semantics
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void aMatchedMemberIsReTaggedAndSiblingsAreUntouched() throws Exception {
        Payload original = member("{\"card\": {\"number\": \"1234\", \"cvv\": \"999\"}}");

        Payload out = masked(transform(mask("$.card.number", "\"0000-0000-0000-0000\"")), original);

        Assertions.assertThat(out).isNotSameAs(original);
        Assertions.assertThat(out.schemaId()).isNull();
        Assertions.assertThat(out.rawSchemaType()).isNull();
        Assertions.assertThat(out.framing()).isNull();
        Assertions.assertThat(reparsed(out)).isEqualTo(json("{\"card\": {\"number\": \"0000-0000-0000-0000\", \"cvv\": \"999\"}}"));
    }

    @Test
    void noMatchReturnsTheMemberReferenceIdentical() throws Exception {
        Payload original = member("{\"a\": 1}");

        Result<Payload> result = outcome(transform(mask("$.missing", "\"x\"")), original);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(original);
    }

    @Test
    void anIntegerReplacementIsSplicedVerbatimIntoAStringPosition() throws Exception {
        // verbatim splice, no coercion — JSON has no position typing, so there is no coercion-failure class
        JsonNode tree = maskedTree(transform(mask("$.n", "42")), member("{\"n\": \"text\"}"));

        Assertions.assertThat(tree.get("n").isInt()).isTrue();
        Assertions.assertThat(tree.get("n").intValue()).isEqualTo(42);
    }

    @Test
    void withFalseZeroAndEmptyStringAreSplicedVerbatim() throws Exception {
        Assertions.assertThat(maskedTree(transform(mask("$.n", "false")), member("{\"n\": 1}")).get("n").isBoolean()).isTrue();
        Assertions.assertThat(maskedTree(transform(mask("$.n", "0")), member("{\"n\": \"x\"}")).get("n").intValue()).isZero();
        Assertions.assertThat(maskedTree(transform(mask("$.n", "\"\"")), member("{\"n\": 1}")).get("n").textValue()).isEmpty();
    }

    @Test
    void aNullLiteralSplicesJsonNullIntoAnyPosition() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.a", MAPPER.nullNode()), mask("$.b", MAPPER.nullNode())),
                member("{\"a\": \"text\", \"b\": {\"nested\": true}}"));

        Assertions.assertThat(tree.get("a").isNull()).isTrue();
        Assertions.assertThat(tree.get("b").isNull()).isTrue();
    }

    @Test
    void aWholeSubtreeIsSplicedAsConfigured() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$.meta", "{\"owner\": \"***\"}")),
                member("{\"meta\": {\"owner\": \"real\", \"extra\": \"gone\"}}"));

        Assertions.assertThat(tree.get("meta").get("owner").textValue()).isEqualTo("***");
        Assertions.assertThat(tree.get("meta").has("extra")).isFalse();
    }

    @Test
    void configuredWholeDatumThenNestedReplacementComposeInOrder() throws Exception {
        JsonNode tree = maskedTree(transform(mask("$", "{\"a\": \"from-first\"}"), mask("$.a", "\"from-second\"")),
                member("{\"a\": \"original\"}"));

        Assertions.assertThat(tree.get("a").textValue()).isEqualTo("from-second");
    }

    @Test
    void theConfiguredReplacementIsNeverAliasedIntoTheMember() throws Exception {
        // the same literal spliced twice must not share nodes — a later in-place edit must not leak
        JsonNode literal = json("{\"inner\": \"shared\"}");
        JsonNode tree = maskedTree(transform(mask("$.a", literal), mask("$.b", literal)),
                member("{\"a\": {\"inner\": \"keep-a\"}, \"b\": {\"inner\": \"keep-b\"}}"));

        Assertions.assertThat(tree.get("a")).isNotSameAs(tree.get("b"));
        Assertions.assertThat(literal.get("inner").textValue()).isEqualTo("shared");
    }

    @Test
    void absentMemberIsReturnedReferenceIdenticalWithoutInspection() throws Exception {
        Result<Payload> result = outcome(transform(mask("$.anything", "\"x\"")), Payload.Null.INSTANCE);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // failure case table
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void bytesMemberFailsPermanentlyNamingReadJson() {
        Payload member = Payload.ofBytes(ByteBuffer.wrap("{}".getBytes(StandardCharsets.UTF_8)));

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("ReadJson");
    }

    @Test
    void schemaTaggedMemberFailsPermanentlyNamingReadJson() {
        SchemaEntry entry = SchemaEntry.of(new ContentId(1), "JSON", Map.of(), Map.of());
        ByteBuffer payload = ByteBuffer.wrap("{}".getBytes(StandardCharsets.UTF_8));
        Payload member = Payload.SchemaTagged.of(new ContentId(1), "JSON", entry,
                payload.asReadOnlyBuffer(), payload.asReadOnlyBuffer(), null);

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("ReadJson");
    }

    @Test
    void emptyMemberFailsClosedAsNonConformance() {
        Throwable t = failure(transform(mask("$.a", "\"x\"")), Payload.Empty.INSTANCE);

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aTreeCarryingANonJsonNodeFailsPermanently() {
        Payload member = Payload.Tree.of((PayloadCodec) new JsonCodec(), new Object());

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("JsonNode");
    }

    @Test
    void aMemberCarryingAForeignRawTypeFailsPermanently() {
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": 1}"), null,
                new ContentId(1), "AVRO", null);

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
        Assertions.assertThat(t.getMessage()).contains("JSON");
    }

    @Test
    void anIncoherentSchemaIdAndEntryPairFailsPermanently() {
        SchemaEntry entry = SchemaEntry.of(new ContentId(2), "JSON", Map.of(), Map.of());
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": 1}"), null,
                new ContentId(1), "JSON", entry);

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("incoherent");
    }

    @Test
    void aCarriedRawTypeDisagreeingWithTheEntryFailsPermanently() {
        SchemaEntry entry = SchemaEntry.of(new ContentId(1), "JSON", Map.of(), Map.of());
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": 1}"), null,
                new ContentId(1), "AVRO", entry);

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("incoherent");
    }

    @Test
    void aCarriedEntryOfAForeignRawTypeFailsPermanently() {
        SchemaEntry entry = SchemaEntry.of(new ContentId(1), "AVRO", Map.of(), Map.of());
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": 1}"), null,
                new ContentId(1), "AVRO", entry);

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
    }

    @Test
    void aForeignResolvedSchemaFailsPermanently() {
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": 1}"), null,
                new ContentId(1), "JSON", "not-an-entry");

        Throwable t = failure(transform(mask("$.a", "\"x\"")), member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("SchemaEntry");
    }

    @Test
    void aLowercaseRawTypeWithoutAResolvedSchemaIsAccepted() throws Exception {
        Payload member = Payload.Tree.of(new JsonCodec(), json("{\"a\": \"original\"}"), null,
                null, "json", null);

        JsonNode tree = maskedTree(transform(mask("$.a", "\"masked\"")), member);

        Assertions.assertThat(tree.get("a").textValue()).isEqualTo("masked");
    }
}
