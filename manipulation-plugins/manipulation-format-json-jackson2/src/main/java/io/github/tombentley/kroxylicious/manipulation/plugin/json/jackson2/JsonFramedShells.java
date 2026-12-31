/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the JSON framing shell for a framing descriptor: the one place the family → shell-class mapping for
 * the JSON encoding lives. The deframing step uses it to wrap its work; the validation steps use it to build a
 * codec whose tag matches the resolved payload's (tag reuse, one parse per member).
 */
public final class JsonFramedShells {

    private JsonFramedShells() {
    }

    /**
     * Returns the shell for the described framing, or {@code null} when the family (or the encoding) is not
     * supported by this module — callers fail closed naming the family.
     * @param framing the framing descriptor of the member (never null)
     * @param schemaId the carried schema id (never null)
     * @return the shell, or null when the family or encoding is unsupported
     */
    public static @Nullable PayloadCodec<JsonNode> codecFor(Framing framing, long schemaId) {
        return switch (framing.family()) {
            case "confluent" -> framing.encoding().equals("strict") ? new ConfluentJsonCodec(schemaId) : null;
            case "header" -> framing.encoding().equals("strict") && framing.header() != null
                    ? new HeaderJsonCodec(schemaId, framing.header(), framing.idBytes())
                    : null;
            default -> null;
        };
    }

    /**
     * The shell to tag a rewritten tree with: the framing-aware shell of the member's own framing family
     * and registry identity (tag-equal to the codec that produced the member's tree when family and encoding
     * match — the normal case), or the given bare codec for an unframed member. The identity triple rides
     * the rewritten tree verbatim either way; a framed member whose identity is not a registry content id,
     * whose raw type is not JSON, or whose framing family or encoding the built-in shells do not serve,
     * fails permanently naming the case.
     *
     * @param member the member the tree was read from (never null)
     * @param bare the codec to use for an unframed member (never null)
     * @return the shell to tag the rewritten tree with
     * @throws PermanentTransformException when the member cannot be re-framed by the built-in shells
     */
    public static PayloadCodec<JsonNode> retagShell(Payload member, PayloadCodec<JsonNode> bare) {
        @Nullable
        String rawType = member.rawSchemaType();
        if (rawType != null && !"JSON".equalsIgnoreCase(rawType.trim())) {
            throw new PermanentTransformException(
                    "raw schema type '" + bounded(rawType) + "' is not JSON; this step rewrites JSON members only");
        }
        @Nullable
        Framing framing = member.framing();
        if (framing == null) {
            // unframed member — the bare codec is tag-compatible with what ReadJson produced
            return bare;
        }
        long id = registryId(member.schemaId());
        @Nullable
        PayloadCodec<JsonNode> shell = codecFor(framing, id);
        if (shell == null) {
            String header = framing.header();
            throw new PermanentTransformException(
                    "no writer shell for framing family '" + bounded(framing.family())
                            + "' with encoding '" + bounded(framing.encoding())
                            + (header == null ? "" : " and header '" + bounded(header) + "'")
                            + " — this step supports the header framing (strict) and the confluent magic-byte "
                            + "framing (strict) only");
        }
        return shell;
    }

    /** The 32-bit content id of a registry-id identity, or a permanent failure naming it. */
    private static long registryId(@Nullable SchemaId schemaId) {
        if (schemaId instanceof ContentId contentId) {
            return contentId.value();
        }
        if (schemaId instanceof GlobalId32 globalId) {
            return globalId.value();
        }
        String simple = schemaId == null ? "null" : schemaId.getClass().getSimpleName();
        throw new PermanentTransformException(
                "the member carries a non-registry schema identity (" + simple
                        + "); a framed member's shell tags registry content ids");
    }

    private static String bounded(String value) {
        int limit = 64;
        return value.length() <= limit ? value : value.substring(0, limit) + "…";
    }
}
