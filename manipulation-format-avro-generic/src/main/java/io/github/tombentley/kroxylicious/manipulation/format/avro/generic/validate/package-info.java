/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Decode-validation helpers for Avro payloads — transitional, pending the recast of the compiler's artifact as
 * a {@code PayloadParser<Object>}. One copy of the Avro rule, shared by every consumer (the enforcer today);
 * the budget walk is allocation-free and bounded — see {@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.validate.AvroValidation}.
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.format.avro.generic.validate;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
