/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The JSON domain-validation plugin: business-domain checks (configured CEL predicates over configured paths)
 * on JSON record members, as a payload-scope step nested in an {@code ApplyTo}'s {@code via:}.
 *
 * <h2>What this is for</h2>
 * <p>A Proxy User declares, per payload member, a list of validations —
 * {@code {path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}} — and the plugin evaluates
 * every sub-check against the positions the entry's path selects. JSON has no schema position types, so the
 * position's identity is the runtime class of the matched node and {@code kind:} is a <em>runtime
 * node-class filter</em>, not a compile-time gate: a matched node no sub-check admits is skipped silently
 * (fail-open), and {@code minMatches} is the only hard presence guard. Checks compile at plugin-init time
 * against an untyped ({@code dyn}) environment — the record path performs zero compilation.</p>
 *
 * <h2>Two parse modes, one config discriminator</h2>
 * <ul>
 *   <li>{@code service} configured — the member is a resolved JSON member: {@code SchemaResolution} + {@code ReadJson} (at the head) &rarr;
 *       {@code schemaForIdAsync} &rarr; the carried tree (no parse in this step) &rarr; domain checks only.
 *       A member that was not resolved fails permanently naming the missing step. The schema in play is used
 *       <em>only</em> for the best-effort pinned-type warning (see {@code PinnedTypes}); conformance is the
 *       previous steps' job ({@code SchemaResolution} + {@code ReadJson}, then {@code SchemaValidation}), never re-checked here.</li>
 *   <li>{@code service} absent — the member is unframed strict JSON: no registry, no framing bytes are read
 *       or written, a framed member fails as malformed JSON (fail closed).</li>
 * </ul>
 *
 * <h2>Threat model</h2>
 * <p>Trusted: the Proxy User's configuration, the proxy runtime, and every plugin on the classpath. Untrusted:
 * Kafka clients, the schema registry, and record bytes. Values flow only into a closed, terminating, no-I/O
 * expression engine; failure output carries code + RFC 6901 locator + the sub-check's static message, never
 * payload values. A hostile producer can at worst fail the record permanently (fail closed) or burn CPU
 * proportional to the tree. See the module README for the full threat model.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
