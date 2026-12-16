/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonCodecTest {

    private final JsonCodec codec = new JsonCodec();

    @Test
    void tagIsTheJsonCodecClassAndANullSchemaKey() {
        assertThat(codec.tag().codec()).isSameAs(JsonCodec.class);
        assertThat(codec.tag().schemaKey()).isNull();
        assertThat(codec.treeType()).isEqualTo(JsonNode.class);
    }

    @Test
    void invalidInputFailsWithALegibleMessage() {
        assertThatThrownBy(() -> codec.read(ByteBuffer.wrap(new byte[]{ 1, 2, 3 })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload is not JSON");
    }

    @Test
    void emptyInputFailsWithALegibleMessage() {
        assertThatThrownBy(() -> codec.read(ByteBuffer.allocate(0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload is not JSON");
    }

    @Test
    void truncatedJsonFailsWithALegibleMessage() {
        assertThatThrownBy(() -> codec.read(utf8("{\"card\":")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload is not JSON");
    }

    @Test
    void unterminatedStringFailsWithALegibleMessage() {
        assertThatThrownBy(() -> codec.read(utf8("\"unterminated")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload is not JSON");
    }

    @Test
    void aJsonNullDocumentIsAValidTree() {
        JsonNode tree = codec.read(utf8("null"));
        assertThat(tree.isNull()).isTrue();
    }

    @Test
    void writeThenReadRoundTripsNestedDocuments() {
        JsonNode original = codec.read(utf8("{\"a\":[{\"b\":null,\"c\":\"x\"}],\"d\":1.5}"));
        JsonNode back = codec.read(codec.write(original));
        assertThat(back).isEqualTo(original);
    }

    @Test
    void writeDoesNotAliasTheCallersTree() {
        JsonNode tree = codec.read(utf8("{\"a\":1}"));
        ByteBuffer encoded = codec.write(tree);
        // mutating the tree must not rewrite the encoded bytes
        ((ObjectNode) tree).put("a", 2);
        JsonNode back = codec.read(encoded);
        assertThat(back.get("a").asInt()).isEqualTo(1);
    }

    static ByteBuffer utf8(String json) {
        return ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8));
    }
}
