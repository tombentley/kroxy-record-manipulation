/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The strict default parsing contract, and the Proxy User override maps on top of it.
 */
class JsonCodecStrictnessTest {

    private final JsonCodec codec = new JsonCodec();

    private static ByteBuffer utf8(String json) {
        return ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8));
    }

    private static String textOf(JsonNode tree) {
        return tree.toString();
    }

    @Test
    void decimalsRoundTripExactly() {
        JsonNode tree = codec.read(utf8("{\"n\": 12345678901234567.89}"));
        assertThat(tree.get("n").isBigDecimal()).isTrue();
        assertThat(tree.get("n").decimalValue()).isEqualByComparingTo("12345678901234567.89");
        // and re-serialising does not corrupt it
        assertThat(textOf(tree)).contains("12345678901234567.89");
    }

    @Test
    void exponentsTooLargeForDoubleSurvive() {
        JsonNode tree = codec.read(utf8("{\"n\": 1e400}"));
        assertThat(tree.get("n").isBigDecimal()).isTrue();
        assertThat(tree.get("n").decimalValue()).isEqualByComparingTo("1E+400");
    }

    @Test
    void integerValuedFloatsKeepTheirExactScale() {
        JsonNode tree = codec.read(utf8("{\"n\": 1e2}"));
        assertThat(tree.get("n").isBigDecimal()).isTrue();
        assertThat(tree.get("n").decimalValue()).isEqualByComparingTo("1E+2");
    }

    @Test
    void wholeDocumentIsRewrittenFaithfullyAfterAnEdit() {
        JsonNode tree = codec.read(utf8("{\"cvv\":\"remove\",\"amount\": 12345678901234567.89,\"flag\": 1e400}"));
        ((com.fasterxml.jackson.databind.node.ObjectNode) tree).remove("cvv");
        String out = textOf(tree);
        assertThat(out).contains("12345678901234567.89").contains("E+400");
    }

    @Test
    void duplicateKeysAreRejected() {
        assertThatThrownBy(() -> codec.read(utf8("{\"role\":\"admin\",\"role\":\"user\"}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
    }

    @Test
    void trailingTokensAreRejected() {
        assertThatThrownBy(() -> codec.read(utf8("{\"a\":1} {\"b\":2}")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.read(utf8("[1] trailing")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void utf16IsRejectedAndUtf8BomIsTolerated() {
        byte[] utf16 = "{\"a\":1}".getBytes(StandardCharsets.UTF_16);
        assertThatThrownBy(() -> codec.read(ByteBuffer.wrap(utf16)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] withBom = new byte[]{ (byte) 0xEF, (byte) 0xBB, (byte) 0xBF, '{', '"', 'a', '"', ':', '1', '}' };
        assertThat(codec.read(ByteBuffer.wrap(withBom)).get("a").asInt()).isEqualTo(1);
    }

    @Test
    void readFeaturesOverrideRelaxesParserStrictness() {
        JsonCodec lax = new JsonCodec(Map.of("ALLOW_JAVA_COMMENTS", true), null);
        assertThat(lax.read(utf8("{\"a\": /* a comment */ 1}")).get("a").asInt()).isEqualTo(1);
    }

    @Test
    void deserializationFeaturesOverrideRelaxesDatabindStrictness() {
        JsonCodec lax = new JsonCodec(null, Map.of("FAIL_ON_READING_DUP_TREE_KEY", false));
        // downstream checks may do their own duplicate handling; this is the Proxy User opting out
        assertThat(lax.read(utf8("{\"role\":\"admin\",\"role\":\"user\"}")).get("role").asText()).isEqualTo("user");
    }

    @Test
    void deserializationFeaturesOverrideCanSetBigDecimalBackToDouble() {
        JsonCodec lax = new JsonCodec(null, Map.of("USE_BIG_DECIMAL_FOR_FLOATS", false));
        assertThat(lax.read(utf8("{\"n\": 1.5}")).get("n").isDouble()).isTrue();
    }

    @Test
    void unknownReadFeatureNameFailsWithALegibleMessage() {
        assertThatThrownBy(() -> new JsonCodec(Map.of("NOPE", true), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("readFeatures")
                .hasMessageContaining("NOPE");
    }

    @Test
    void unknownDeserializationFeatureNameFailsWithALegibleMessage() {
        assertThatThrownBy(() -> new JsonCodec(null, Map.of("NOPE", true)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deserializationFeatures")
                .hasMessageContaining("NOPE");
    }

    @Test
    void strictDefaultIsUsedWhenOverridesAreNull() {
        JsonCodec explicit = new JsonCodec(null, null);
        assertThat(explicit.read(utf8("{\"n\": 1e2}")).get("n").isBigDecimal()).isTrue();
    }

    @Test
    void nestingDepthLimitIsPinned() {
        assertThat(codec.read(utf8("[".repeat(256) + "]".repeat(256))).isArray()).isTrue();
        assertThatThrownBy(() -> codec.read(utf8("[".repeat(257) + "]".repeat(257))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void documentLengthLimitIsPinned() {
        assertThatThrownBy(() -> codec.read(utf8("[" + "1,".repeat(6_000_000) + "1]")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stringLengthLimitIsPinned() {
        assertThat(codec.read(utf8("{\"s\":\"" + "a".repeat(1_000_000) + "\"}")).get("s").asText()).hasSize(1_000_000);
        assertThatThrownBy(() -> codec.read(utf8("{\"s\":\"" + "a".repeat(1_000_001) + "\"}")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void numberLengthLimitIsPinned() {
        assertThat(codec.read(utf8("{\"n\":" + "1".repeat(1000) + "}")).get("n").decimalValue()).isNotNull();
        assertThatThrownBy(() -> codec.read(utf8("{\"n\":" + "1".repeat(1001) + "}")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nameLengthLimitIsPinned() {
        assertThat(codec.read(utf8("{\"" + "n".repeat(50_000) + "\":1}")).size()).isEqualTo(1);
        assertThatThrownBy(() -> codec.read(utf8("{\"" + "n".repeat(50_001) + "\":1}")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
