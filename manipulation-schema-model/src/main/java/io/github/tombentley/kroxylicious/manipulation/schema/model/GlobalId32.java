/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

/**
 * An Apicurio global id in {@code globalId} mode — the id Apicurio returns for ccompat lookups when
 * configured to hand out global ids rather than content ids. Four bytes (signed int) on the wire, the
 * same width as {@link ContentId} but a distinct namespace: an Apicurio {@code GlobalId32(7)} and a
 * Confluent {@code ContentId(7)} name different schemas.
 *
 * <p>Value equality across JVMs is the contract; see {@link SchemaId}.</p>
 * @param value the registry's global id (opaque; any {@code int} the wire can carry)
 */
public record GlobalId32(int value) implements SchemaId {

    @Override
    public String describe() {
        return "GlobalId32(" + value + ")";
    }
}
