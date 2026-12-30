/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodecConformanceTest;

/**
 * The conformance contract, run against the Jackson 2 JSON codec.
 */
class JsonCodecConformanceTest extends PayloadCodecConformanceTest<JsonNode> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    protected PayloadCodec<JsonNode> codec() {
        return new JsonCodec();
    }

    @Override
    protected JsonNode sampleTree() {
        ObjectNode tree = MAPPER.createObjectNode();
        tree.set("name", TextNode.valueOf("tofu"));
        ArrayNode tags = tree.putArray("tags");
        tags.add("a").add("b");
        tree.set("count", IntNode.valueOf(3));
        tree.set("score", DecimalNode.valueOf(new BigDecimal("1.5")));
        tree.set("active", BooleanNode.TRUE);
        tree.set("nothing", NullNode.getInstance());
        ObjectNode nested = tree.putObject("nested");
        ArrayNode values = nested.putArray("a");
        values.add(1).add(2);
        return tree;
    }

    @Override
    protected byte[] goldenWire() {
        return "{\"name\":\"tofu\",\"tags\":[\"a\",\"b\"],\"count\":3,\"score\":1.5,\"active\":true,\"nothing\":null,\"nested\":{\"a\":[1,2]}}"
                .getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected byte[] invalidWire() {
        return new byte[]{ 1, 2, 3 };
    }
}
