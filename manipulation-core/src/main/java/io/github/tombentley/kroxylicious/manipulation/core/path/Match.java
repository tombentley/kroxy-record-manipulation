/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.core.path;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A single position selected by a {@link PathProgram}, delivered by a binding's walk.
 *
 * <p>The accessors are deliberately {@code Object}-typed: the format tree node and the position type vary per
 * position and per format, and this package cannot import a format. The contract is documented here; each
 * binding pins the concrete types in its own javadoc (Avro pins {@code value()} to the Avro tree/Utf8 family and
 * {@code position()} to {@code Schema}; Protobuf pins {@code position()} to {@code FieldDescriptor}). Consumers
 * that know which binding they are running against downcast against that binding's pinned types.</p>
 *
 * <p>Instances are delivered during the binding's walk. A caller must not retain a {@code Match} beyond the
 * iteration that delivered it unless the binding's javadoc says otherwise.</p>
 */
public interface Match {

    /**
     * The RFC 6901 locator of the matched position; unbounded. {@code ""} is the root — a match on the whole
     * value names no position at all. Map keys are emitted escaped ({@code ~0}/{@code ~1}); array items carry
     * a decimal index; records carry the schema field name. Unions and oneofs contribute no segment. Control
     * characters pass through unmodified — escaping them is the job of whatever renders the locator, never of
     * this method. A record field or map key named with {@code /} or {@code ~} locates unambiguously; a locator
     * is unambiguous only where map keys are unique along the path (duplicates match every such entry).
     *
     * @return the locator of the matched position
     */
    String locator();

    /**
     * The format tree node at the matched position. Binding-pinned concrete types — see the binding's javadoc
     * (Avro: e.g. {@code CharSequence}/{@code Utf8} for strings; Protobuf: e.g. {@code String}, {@code Integer},
     * {@code ByteString}, {@code DynamicMessage}). {@code null} where the binding's javadoc says the format
     * represents a present null that way — Avro's null value is the Java {@code null}, and a nullable position
     * holding null is still a position; JSON delivers a null node object instead, never {@code null}.
     *
     * @return the value at the position, in the format's own representation; may be {@code null} where the
     *         binding's javadoc permits
     */
    @Nullable
    Object value();

    /**
     * The position in the format's own terms. Binding-pinned concrete types — see the binding's javadoc
     * (Avro: the position's {@code Schema}; Protobuf: the position's {@code FieldDescriptor}).
     *
     * @return the position, in the format's own representation
     */
    Object position();

    /**
     * Replaces the value at the position with {@code newValue}. Semantics are binding-defined — see the
     * binding's javadoc for what types it accepts and how the replacement is written back into the tree.
     * {@code null} is accepted where the binding's javadoc says the format represents null that way (Avro's
     * null value is the Java {@code null}; JSON has a null node instead and rejects it). Validation-style
     * consumers never call this method; masking and encryption do.
     *
     * @param newValue the replacement value, in the format's own representation; may be {@code null} where
     *        the binding's javadoc permits
     */
    void replace(@Nullable Object newValue);
}
