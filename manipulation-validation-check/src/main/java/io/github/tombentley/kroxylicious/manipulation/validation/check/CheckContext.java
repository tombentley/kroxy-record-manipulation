/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Everything a check sees about one matched position: where it is ({@code locator}, RFC 6901), what the
 * format calls the position ({@code position} — the binding-pinned token, e.g. {@code Schema} for Avro or
 * {@code FieldDescriptor} for Protobuf; {@code null} when the binding has no position object), the converted
 * value ({@code value}) and the whole converted document ({@code document}).
 *
 * <p>{@code document} is what the {@code this} binding is bound to in the check expression — the whole
 * converted member tree, as nested {@link CheckValue.Map}/{@link CheckValue.List}/scalars. Cross-field
 * invariants ("end ≥ start", "splits sum to total") need no path machinery: they are ordinary checks over
 * {@code this}.</p>
 *
 * <p>The locator is raw and unbounded here; bounding (256, escaped) happens at the sink that renders it
 * — {@link io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem}. Control characters
 * in it are escaped there, never here. {@code ""} is the root.</p>
 */
public record CheckContext(String locator,
                           @Nullable Object position,
                           CheckValue value,
                           CheckValue document) {

    /**
     * Rejects null locator, value and document. The position token may be null (bindings without one).
     */
    public CheckContext {
        Objects.requireNonNull(locator, "locator must not be null (\"\" is the root)");
        Objects.requireNonNull(value, "value must not be null");
        Objects.requireNonNull(document, "document must not be null");
    }
}
