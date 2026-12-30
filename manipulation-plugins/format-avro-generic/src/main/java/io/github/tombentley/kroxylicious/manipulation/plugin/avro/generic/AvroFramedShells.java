/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Builds the Avro framing shell for a framing descriptor: the one place the family → shell-class mapping for
 * the Avro encoding lives. The deframing step uses it to wrap its work; the validation steps use it to build a
 * codec whose tag matches the resolved payload's (tag reuse, one parse per member).
 */
public final class AvroFramedShells {

    private AvroFramedShells() {
    }

    /**
     * Returns the shell for the described framing and encoding, or {@code null} when the family, the encoding
     * or the framing is not supported by this module — callers fail closed naming it.
     * @param framing the framing descriptor of the member (never null)
     * @param schemaId the carried schema id (never null)
     * @param schema the writer schema to construct the inner codec with (never null)
     * @param encoding the Avro encoding — {@code binary} or {@code json} (never null)
     * @return the shell, or null when the combination is unsupported
     */
    public static @Nullable PayloadCodec<Object> codecFor(Framing framing, long schemaId, Schema schema,
                                                          String encoding) {
        return switch (framing.family()) {
            case "confluent" -> switch (encoding) {
                case "binary" -> new ConfluentAvroGenericCodec(schemaId, schema);
                case "json" -> new ConfluentAvroJsonCodec(schemaId, schema);
                default -> null;
            };
            case "header" -> framing.header() == null ? null : switch (encoding) {
                case "binary" -> new HeaderAvroGenericCodec(schemaId, schema, framing.header(), framing.idBytes());
                case "json" -> new HeaderAvroJsonCodec(schemaId, schema, framing.header(), framing.idBytes());
                default -> null;
            };
            default -> null;
        };
    }
}
