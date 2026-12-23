/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The failure model shared by both plugin scopes: the one categorisation channel a manipulated pipeline
 * understands, and nothing else.</p>
 *
 * <p>A step — record scope or payload scope — signals permanent versus temporary failure by throwing
 * {@link io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException} or
 * {@link io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException} (or a subclass
 * of either). The calling machinery preserves the categorisation; any other exception type is treated as
 * permanent. The hierarchy is sealed: {@link io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException}
 * is permitted to be extended by exactly those two types, fixed for the lifetime of an SPI major version.
 * Subclassing a case is additive; adding a third case is a breaking change.</p>
 *
 * <p>Both contracts reference these types: record scope carries them in
 * {@code io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure}, payload scope defines its
 * failure semantics in terms of them — either may do so without importing the other, which is why the error
 * model lives in its own package rather than inside either scope. Never catch or rely on exception types that
 * flow across a step boundary; never rely on message text. The specific stack and attribution wrapping applied
 * across the boundary is unspecified beyond the categorisation.</p>
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException} belongs here
 * for the same reason: a payload-scope, permanent (never a registry fault) outcome of the parse-and-check
 * channel — {@code spi.payload}'s vocabulary mapped to the one failure taxonomy both scopes share.
 * {@link io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException} is its sibling for the
 * domain-validation channel — a payload that conforms to its schema but violates a configured business rule;
 * the two are distinct failure classes with distinct causes, never to be collapsed in metrics or logs.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.spi.error;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
