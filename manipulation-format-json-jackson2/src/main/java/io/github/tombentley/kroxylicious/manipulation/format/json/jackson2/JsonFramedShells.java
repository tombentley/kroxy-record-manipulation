/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the JSON framing shell for a framing descriptor: the one place the family → shell-class mapping for
 * the JSON encoding lives. The deframing step uses it to wrap its work; the validation steps use it to build a
 * codec whose tag matches the deframed payload's (tag reuse, one parse per member).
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
}
