/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.io.IOException;
import java.nio.ByteBuffer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * A Jackson 2 codec for JSON documents, trees represented as {@link JsonNode}. The codec is schemaless: its
 * {@link CodecTag} carries the codec's own class and a null schema key.
 *
 * <p>Instances are stateless apart from the underlying {@link ObjectMapper}, which is configured once at class
 * load and shared; the codec is thread-safe.</p>
 */
public final class JsonCodec implements PayloadCodec<JsonNode> {

    private static final CodecTag TAG = new CodecTag(JsonCodec.class, null);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Creates the codec. Instances are interchangeable; typically one is created per configuring step.
     */
    public JsonCodec() {
    }

    @Override
    public CodecTag tag() {
        return TAG;
    }

    @Override
    public JsonNode read(ByteBuffer bytes) {
        byte[] remaining = new byte[bytes.remaining()];
        bytes.duplicate().get(remaining);
        try {
            JsonNode tree = MAPPER.readTree(remaining);
            if (tree == null || tree.isMissingNode()) {
                // readTree reports empty or all-whitespace input as a MissingNode rather than throwing
                throw new IllegalArgumentException("payload is not JSON: no content");
            }
            return tree;
        }
        catch (IOException e) {
            String detail = e instanceof JsonProcessingException jpe ? jpe.getOriginalMessage() : e.getMessage();
            throw new IllegalArgumentException("payload is not JSON: " + detail, e);
        }
    }

    @Override
    public ByteBuffer write(JsonNode tree) {
        try {
            return ByteBuffer.wrap(MAPPER.writeValueAsBytes(tree));
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("tree could not be encoded as JSON: " + e.getOriginalMessage(), e);
        }
    }

    @Override
    public Class<JsonNode> treeType() {
        return JsonNode.class;
    }
}
