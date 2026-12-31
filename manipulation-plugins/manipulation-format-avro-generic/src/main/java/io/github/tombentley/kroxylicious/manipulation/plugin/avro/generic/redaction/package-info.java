/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The Avro redaction plugin: configured YAML literals, coerced to each selected position's schema, spliced into
 * the Avro generic tree, as a payload-scope step nested in an {@code ApplyTo}'s {@code via:}.
 *
 * <h2>What this is for</h2>
 * <p>A Proxy User declares, per payload member, a list of masks —
 * {@code {path, with | withBase64}} — and the plugin rewrites the positions the entries select. Avro has
 * schema position types, so every replacement is <em>coerced to the position's schema</em> (unions try
 * declaration-order branches; the first branch the value fully coerces to wins): the member stays schema-valid
 * by construction, and the same schema re-encodes it.</p>
 *
 * <h2>The parse path</h2>
 * <p>{@code SchemaResolution} + {@code ReadAvro} (at the head) → the carried entry → the carried tree, reached
 * through the member's own codec tag (zero parses in this step) → walk (the entry's path) → coerce → splice in place →
 * {@code context.write(carriedCodec, tree)}. Unless nothing matched, the member is written back with the
 * carried shell codec, which re-frames at the enclosing {@code ApplyTo}'s boundary — this step never parses,
 * produces or re-applies framing itself. Conformance is the previous steps' job; a payload that does not
 * conform fails at the read step or at {@code SchemaValidation}, never reaches the mask. A payload
 * that is not ours (no tag match) falls back to the strict artifact parse; such a member that <em>does</em>
 * match a mask fails permanently — there is no honest framing to hand the masked datum back with.</p>
 *
 * <h2>Zero-candidate selectors</h2>
 * <p>A selector that enumerates zero candidate positions against the compiled schema (a typo, a renamed
 * field) can never match any record under that schema. At the first record under a {@code (schemaId, flavor)}
 * pair, every entry is enumerated and a zero answer poisons the artifact permanently (fail closed); the
 * verdict is cached per {@code (schemaId, flavor)}. Record-level absence of an optional selected position is
 * normal and passes.</p>
 *
 * <h2>Threat model</h2>
 * <p>Trusted: the Proxy User's configuration, the proxy runtime, and every plugin on the classpath. Untrusted:
 * Kafka clients, the schema registry, and record bytes. Failure output carries the configured path + RFC 6901
 * locator + the expected type at the position, never payload values. A hostile producer can at worst fail the
 * record permanently (fail closed) or burn CPU proportional to the tree; a hostile configuration cannot smuggle
 * payload content into a message. See the module README for the full threat model.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
