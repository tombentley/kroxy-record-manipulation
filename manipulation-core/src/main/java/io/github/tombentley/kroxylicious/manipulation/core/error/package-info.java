/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The failure topic: the one categorisation channel a manipulated pipeline understands, and nothing else —
 * the sealed {@link io.github.tombentley.kroxylicious.manipulation.core.error.TransformException} hierarchy
 * both scopes throw, the payload-fault outcomes of the parse-and-check and domain-validation channels, the
 * registry-client failure types, and the record-scope failure report. Mixed kinds by design: exceptions,
 * outcome-carrying failure data and the report both scopes share — the topic, not a kind of thing.</p>
 *
 * <p><b>Audience and coverage.</b> This package is covered by the SPI-compatibility policy. Never catch or
 * rely on exception types that flow across a step boundary; never rely on message text.</p>
 *
 * <p>A step — record scope or payload scope — signals permanent versus temporary failure by throwing
 * {@link io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException} or
 * {@link io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException} (or a subclass
 * of either). The calling machinery preserves the categorisation; any other exception type is treated as
 * permanent. The hierarchy is sealed: {@link io.github.tombentley.kroxylicious.manipulation.core.error.TransformException}
 * is permitted to be extended by exactly those two types, fixed for the lifetime of an SPI major version.
 * Subclassing a case is additive; adding a third case is a breaking change.</p>
 *
 * <p>Both contracts reference these types: record scope carries them through
 * {@link io.github.tombentley.kroxylicious.manipulation.core.error.StepFailure}, the fold-manufactured failure
 * report passed to a step's {@code recover} method and to the terminal failure handling — deliberately
 * <em>not</em> an outcome, and not permitted by {@code StepOutcome} — and payload scope defines its
 * failure semantics in terms of the same hierarchy. The specific stack and attribution wrapping applied
 * across a step boundary is unspecified beyond the categorisation.</p>
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.core.error.SchemaConformanceException} belongs here:
 * a payload-scope, permanent (never a registry fault) outcome of the parse-and-check channel —
 * {@code core.payload}'s vocabulary mapped to the one failure taxonomy both scopes share.
 * {@link io.github.tombentley.kroxylicious.manipulation.core.error.ValidationException} is its sibling for the
 * domain-validation channel — a payload that conforms to its schema but violates a configured business rule;
 * the two are distinct failure classes with distinct causes, never to be collapsed in metrics or logs.</p>
 *
 * <p>The registry- and schema-content failure types live here too, layered on the same hierarchy — the shared
 * categorisation channel for the fetch-time realm:</p>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.error.RegistryContentException}
 *       — permanent; the bytes or the content the registry holds are unusable (unparsable or uncompilable
 *       schema, non-JSON or schema-less 2xx body, non-404 4xx, non-conformant payload, a per-flavor compile
 *       failure recorded on the entry). Retrying with the same input will not help.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.error.RegistryUnavailableException}
 *       — temporary; the registry could not be reached or gave a transient answer (network, timeout, 5xx).
 *       The record is not at fault.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.error.SchemaResolvingException}
 *       — temporary; a registry-backed codec was asked to read a cold id. The enclosing plugin fetches, primes
 *       and retries; codecs never block.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.error.SchemaNotFoundException}
 *       — permanent; the registry answered HTTP 404: well-formed "not registered". Its own type, so callers can
 *       tell a miss from an outage without inspecting messages.</li>
 * </ul>
 *
 * <p>One copy of each rule is used by the registry client, the compilers' callers, the validation plugin and
 * any framing consumer — categorisation never diverges between them. Subclassing any of these to add
 * structure is additive and legal; a subclass must not change what the type means.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.error;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
