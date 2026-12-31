/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The JSON redaction plugin: path-selected masking of JSON record members — a configured {@code {path, with}}
 * binding replacing the positions the path selects with the configured JSON value, spliced verbatim, as a
 * payload-scope step nested in an {@code ApplyTo}'s {@code via:}.
 *
 * <h2>What this is for</h2>
 * <p>A Proxy User declares, per payload member, a list of masks — {@code {path, with}} — and the plugin replaces
 * the values the entries' paths select with the configured replacement. The replacement is spliced verbatim:
 * JSON has no position typing, so there is no coercion, no coercion-failure class, and no
 * schema in the loop for the splice itself. The typical use is redaction before a record leaves a trust
 * boundary: {@code $.card.number} → {@code "0000-0000-0000-0000"}, {@code $..cvv} → {@code "000"}.</p>
 *
 * <h2>How the member is read</h2>
 * <ul>
 *   <li>The member arrives as a {@code Payload.Tree} produced by {@code ReadJson} — schemaless, or carrying the
 *       identity a {@code SchemaResolution} + {@code ReadJson} head attached. The tree is reached through
 *       {@code Payload#tree()}: no re-parse, no registry call, no codec reconstruction. The carried entry is
 *       optional; when present it is coherence-checked (identity vs entry vs raw type) and must be JSON. A member
 *       carrying no identity is masked the same way.</li>
 *   <li>A pipelined member that skipped the read step — {@code Payload.Bytes} (unresolved) or
 *       {@code Payload.SchemaTagged} (resolved but unread) — fails permanently naming {@code ReadJson}.</li>
 *   <li>Matched slots are mutated in place on the owned tree (the read step produced it fresh for this member);
 *       a member whose paths select nothing is returned reference-identical at zero cost. The configured
 *       replacement literal is deep-copied per matched position, so a member never aliases the configuration and
 *       sibling positions of one mask never alias each other.</li>
 * </ul>
 *
 * <h2>Threat model</h2>
 * <p>Trusted: the Proxy User's configuration and the proxy classpath. Untrusted: Kafka clients, the schema
 * registry and record bytes. Failure output is static messages plus the configured path — never payload values,
 * never a replacement fragment, and no locator is carried (a splice has no positional failure mode to localize).
 * Masking cannot fail on content: there is no
 * value to reject. A configured path no position in the carried framed schema can ever match is surfaced as a
 * best-effort WARN (once per schema id; never an error), so a dead mask is not silently inert — schemaless
 * members carry no schema document and are never analysed. A hostile producer can at worst fail the record
 * permanently (fail closed) or burn CPU proportional to the tree. See the module README for the full threat
 * model.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
