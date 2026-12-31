/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The Avro domain-validation plugin: business-domain checks (configured CEL predicates over configured paths)
 * on Confluent-framed Avro record members, as a payload-scope step nested in an {@code ApplyTo}'s
 * {@code via:}.
 *
 * <h2>What this is for</h2>
 * <p>A Proxy User declares, per payload member, a list of validations —
 * {@code {path, code?, minMatches, maxMatches?, checks: [{kind, check, message}]}} — and the plugin evaluates
 * every sub-check against the positions the entry's path selects. Avro has schema position types, so
 * {@code kind:} is a compile-time gate, not a runtime filter: at the first record under an artifact, every
 * entry is compiled once per candidate position-type signature the schema can produce, every candidate must be
 * admitted by at least one sub-check, and every sub-check must be admitted by at least one candidate — both
 * failure classes poison the artifact permanently (fail closed). The record path performs no compilation;
 * the per-artifact compilation is cached.</p>
 *
 * <h2>The parse path</h2>
 * <p>{@code SchemaResolution} + {@code ReadAvro} (at the head) → the carried entry → the carried tree, reached
 * through the member's own codec tag (zero parses in this step) → walk → convert
 * (see {@link io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue CheckValue}) → evaluate.
 * Conformance is the previous steps' job; a payload that does not conform fails at the read step or at
 * {@code SchemaValidation}, never reaches the checks. A payload that is not ours (no tag match) falls back
 * to the strict artifact parse.</p>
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
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
