/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A cheap identity tag for a payload codec: the codec's own identity and, where the codec's payloads carry a
 * schema, the identity of that schema. Created once, when the codec is configured, and not expected to change
 * over the codec's lifetime.
 *
 * <p>{@code codecId} identifies the codec family and version as a short, well-known name such as
 * {@code "json"}, {@code "avro"} or {@code "record-encryption.v1"}. It is compared by equality only and is
 * never parsed by the calling framework; choose a name that will not be reused for a different encoding
 * later.</p>
 *
 * <p>{@code schemaKey} identifies the schema a payload carries, or is null for schemaless codecs (JSON is the
 * usual example). Where a payload carries a registry content id, the id (a {@link Long}) is the natural key.
 * Otherwise an SDK-canonical fingerprint (a {@link String}) is appropriate — for Avro, a structural schema
 * hash; for Protobuf, a hash of the serialized descriptor. Whatever the key, it is compared with
 * {@link Objects#equals(Object, Object)}, so it must be an immutable type with value equality that holds
 * across JVMs; identity-based keys (or mutable collections) silently break the reuse check.</p>
 *
 * <p>A payload is treated as carrying a tree of this codec when the codec id and the schema key are both
 * equal, as a cheap pre-check before the tree type is tested. Both components must behave the same in
 * {@code equals} and {@code hashCode}.</p>
 *
 * @param codecId the codec's identity (never null, never blank)
 * @param schemaKey the schema identity for the payloads this codec produces and consumes, or null for a
 *                  schemaless codec
 */
public record CodecTag(String codecId, @Nullable Object schemaKey) {

    /**
     * Creates a tag.
     * @param codecId the codec's identity (never null, never blank)
     * @param schemaKey the schema identity, or null for a schemaless codec
     * @throws NullPointerException if {@code codecId} is null
     * @throws IllegalArgumentException if {@code codecId} is blank
     */
    public CodecTag {
        Objects.requireNonNull(codecId, "codecId must not be null");
        if (codecId.isBlank()) {
            throw new IllegalArgumentException("codecId must not be blank");
        }
    }
}
