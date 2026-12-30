/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The schema identity a resolving step attached to a payload: carried as one unit, replaced as one unit.
 * All three components are null when nothing was attached, which is a well-formed state — a member no
 * resolving step has seen. The resolved schema is opaque to the SPI. Package-private; not part of the
 * contract — the accessors on {@link Payload} are.
 */
final class IdentityState {

    @Nullable
    final SchemaId schemaId;
    @Nullable
    final String rawSchemaType;
    @Nullable
    final Object resolvedSchema;

    IdentityState(@Nullable SchemaId schemaId, @Nullable String rawSchemaType,
                  @Nullable Object resolvedSchema) {
        this.schemaId = schemaId;
        this.rawSchemaType = requireUsable(rawSchemaType);
        this.resolvedSchema = resolvedSchema;
    }

    private static @Nullable String requireUsable(@Nullable String rawSchemaType) {
        if (rawSchemaType != null && rawSchemaType.isBlank()) {
            throw new IllegalArgumentException("rawSchemaType must not be blank when carried");
        }
        return rawSchemaType;
    }
}
