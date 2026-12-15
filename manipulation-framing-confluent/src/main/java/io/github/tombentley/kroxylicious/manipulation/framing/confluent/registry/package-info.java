/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Compile-time registry schema infrastructure, shared by the validation helpers, the registry client and
 * the (future) framed codecs: {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaEntry}
 * — a fetched schema, parsed/compiled once at fetch time and immutable thereafter.
 *
 * <p>This package does no I/O. Fetching, caching and the client itself live here too (they land with the
 * registry client); the framing module holds the whole family so codecs and the enforcer share one view of
 * the registry: one id space, one compile path, one set of failure types.</p>
 *
 * <p>Apicurio ccompat is configuration, not classes: ccompat serves the same 4-byte {@code CONFLUENT_PAYLOAD}
 * framing and the same {@code /schemas/ids/{id}} surface, keyed by {@code contentId} (default) or
 * {@code globalId} (v2-era mode) — the id space is the registry's, not this package's. The Apicurio v2
 * 8-byte framing is a different envelope and is deliberately unsupported.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
