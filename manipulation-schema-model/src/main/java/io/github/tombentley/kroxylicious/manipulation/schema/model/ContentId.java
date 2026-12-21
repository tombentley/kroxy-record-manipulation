/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

/**
 * A Confluent-family content id — the {@code Content-Id} the Confluent Schema Registry mints for
 * {@code POST /schemas/ids/{id}} lookups, used by the Confluent serializers, by Apicurio ccompat in its
 * default {@code contentId} mode and by Apicurio native v3 defaults. Four bytes (signed int) on the wire.
 *
 * <p>Value equality across JVMs is the contract; see {@link SchemaId}.</p>
 * @param value the registry's content id (opaque; any {@code int} the wire can carry)
 */
public record ContentId(int value) implements SchemaId {

    @Override
    public String describe() {
        return "ContentId(" + value + ")";
    }
}
