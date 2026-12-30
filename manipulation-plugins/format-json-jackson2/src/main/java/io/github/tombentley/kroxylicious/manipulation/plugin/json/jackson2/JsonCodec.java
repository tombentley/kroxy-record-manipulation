/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.core.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A Jackson 2 codec for JSON documents, trees represented as {@link JsonNode}. The codec is schemaless: its
 * {@link CodecTag} carries the codec's own class and a null schema key.
 *
 * <p>Payloads must be UTF-8 (a single leading UTF-8 BOM is tolerated and stripped). Parsing is strict: trailing
 * content after the root value, duplicate object keys, and non-numeric deviations from RFC 8259 are rejected,
 * and floating-point numbers are read as {@link java.math.BigDecimal} so re-encoding an edited tree does not
 * alter the decimal form of unrelated numbers. Proxy Users can relax or adjust the mapper with the feature
 * override maps — see {@link #JsonCodec(Map, Map)} and {@code FeatureConfigurations}.</p>
 *
 * <p>Instances created with no-argument constructor are stateless apart from the shared strict
 * {@link ObjectMapper} and are thread-safe. Instances created with overrides own a private mapper.</p>
 */
public final class JsonCodec implements PayloadCodec<JsonNode> {

    private static final CodecTag TAG = new CodecTag(JsonCodec.class, null);
    private static final ObjectMapper DEFAULT_MAPPER = FeatureConfigurations.strictMapper(null, null);

    private final ObjectMapper mapper;

    /**
     * Creates the codec with the strict default mapper. Instances are interchangeable; typically one is created
     * per configuring step.
     */
    public JsonCodec() {
        this.mapper = DEFAULT_MAPPER;
    }

    /**
     * Creates a codec whose mapper applies the given feature overrides on top of the strict defaults.
     * @param readFeatures {@code JsonReadFeature} overrides by enum-constant name, or null
     * @param deserializationFeatures {@code DeserializationFeature} overrides by enum-constant name, or null
     * @throws IllegalArgumentException if a key is not a known feature name
     */
    public JsonCodec(@Nullable Map<String, Boolean> readFeatures, @Nullable Map<String, Boolean> deserializationFeatures) {
        this.mapper = FeatureConfigurations.strictMapper(readFeatures, deserializationFeatures);
    }

    @Override
    public CodecTag tag() {
        return TAG;
    }

    @Override
    public JsonNode read(ByteBuffer bytes) {
        byte[] remaining = new byte[bytes.remaining()];
        bytes.duplicate().get(remaining);
        String document = FeatureConfigurations.decodeUtf8(remaining);
        try {
            JsonNode tree = mapper.readTree(document);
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
            return ByteBuffer.wrap(mapper.writeValueAsBytes(tree));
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
