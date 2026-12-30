/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A cheap identity tag for a payload codec: the codec's own class and, where the codec's payloads carry a
 * schema, the identity of that schema. Created once, when the codec is configured, and not expected to change
 * over the codec's lifetime.
 *
 * <p>{@code codec} identifies the codec itself by its {@link Class} object. The class <em>is</em> the
 * identity: two codecs are the same codec iff they are the same class, and the reuse check compares the
 * classes with {@code ==}, never with {@code equals}. Identity is globally unique by class and package — no
 * two different encodings may ever report the same class, and third-party codecs get their namespacing from
 * the compiler and the class loader, not from a string convention.</p>
 *
 * <p>The class is the identity, so codecs and SPI-visible modules must not be shaded, relocated or
 * repackaged. A shaded duplicate is a different {@code Class}: every tag check silently deopts to
 * re-encode+parse. That is never corruption, but the zero-marshalling rule stops working for any pipeline
 * whose steps load the shaded copy.</p>
 *
 * <p>{@code schemaKey} identifies the schema a payload carries, or is null for schemaless codecs (JSON is the
 * usual example). Where a payload carries a registry content id, a typed {@link SchemaId} is the natural key —
 * registry-backed codecs create one codec instance per schema id and tag each instance with its id, so codecs
 * report {@code (CodecClass, id)} by construction; an untyped {@code Long} remains accepted and compared by
 * {@link Objects#equals(Object, Object)}. Otherwise an SDK-canonical fingerprint (a
 * {@link String}) is appropriate — for Avro, a structural schema hash; for Protobuf, a hash of the
 * serialized descriptor. Whatever the key, it is compared with {@link Objects#equals(Object, Object)}, so it
 * must be an immutable type with value equality that holds across JVMs; identity-based keys (or mutable
 * collections) silently break the reuse check. Note that registry ids are unique only within the registry
 * that issued them: two registries in one JVM may hand out the same id for different schemas. Schemaless
 * codecs are unaffected (null key); a codec serving more than one registry must widen its key (e.g. a
 * fingerprint rather than the raw id).</p>
 *
 * <p>A payload is treated as carrying a tree of this codec when the codec class and the schema key are both
 * equal, as a cheap pre-check before the tree type is tested. The codec class is compared with {@code ==}
 * (identity); the schema key is compared with {@link Objects#equals(Object, Object)}. The {@code treeType()}
 * check is deliberately separate and remains mandatory — Avro and Protobuf have no common tree supertype,
 * and parallel Jackson major lines split their tree types.</p>
 *
 * @param codec the codec's own class (never null)
 * @param schemaKey the schema identity for the payloads this codec produces and consumes, or null for a
 *                  schemaless codec
 */
public record CodecTag(Class<? extends PayloadCodec<?>> codec, @Nullable Object schemaKey) {

    /**
     * Creates a tag.
     * @param codec the codec's own class (never null)
     * @param schemaKey the schema identity, or null for a schemaless codec
     * @throws NullPointerException if {@code codec} is null
     */
    public CodecTag {
        Objects.requireNonNull(codec, "codec must not be null");
    }

    @Override
    public String toString() {
        return "CodecTag[" + codec.getSimpleName() + ", schemaKey=" + schemaKey + "]";
    }
}
