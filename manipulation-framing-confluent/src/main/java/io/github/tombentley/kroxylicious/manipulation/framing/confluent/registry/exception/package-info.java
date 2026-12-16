/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The shared failure types of the Confluent framing family, layered on the sealed failure model of the
 * payload/record SPI ({@code PermanentTransformException} / {@code TemporaryTransformException}):
 *
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException}
 *       — permanent; the bytes or the content the registry holds are unusable (unparsable or uncompilable
 *       schema, non-JSON or schema-less 2xx body, non-404 4xx, non-conformant payload). Retrying with the same input will not help.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryUnavailableException}
 *       — temporary; the registry could not be reached or gave a transient answer (network, timeout, 5xx). The record is not at fault.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.SchemaResolvingException}
 *       — temporary; a registry-backed codec was asked to read a cold id. The enclosing plugin fetches, primes
 *       and retries; codecs never block.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.SchemaNotFoundException}
 *       — permanent; the registry answered HTTP 404: well-formed "not registered". Its own type, so callers can
 *       tell a miss from an outage without inspecting messages.</li>
 * </ul>
 *
 * <p>One copy of each rule is used by the registry client, the validation helpers, the enforcer and the
 * framed codecs — categorisation never diverges between them. Subclassing any of these to add
 * structure is additive and legal; a subclass must not change what the type means.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
