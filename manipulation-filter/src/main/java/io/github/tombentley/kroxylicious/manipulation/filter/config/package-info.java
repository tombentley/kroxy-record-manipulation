/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The configuration model of the manipulation filter: the YAML shape a Proxy User configures, as records.
 *
 * <p>Binding comes from the proxy's configuration parser, which is strict: an unknown key anywhere in the
 * filter's configuration fails startup. Required keys are marked with {@code @JsonProperty(required = true)};
 * anything else defaults, and every default is documented on the record component. Beyond YAML binding,
 * cross-field and value validation is performed when the filter starts — by the compact constructors of the
 * records here and by the filter's initialization — with failures reported as startup errors that name the
 * offending key.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.filter.config;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
