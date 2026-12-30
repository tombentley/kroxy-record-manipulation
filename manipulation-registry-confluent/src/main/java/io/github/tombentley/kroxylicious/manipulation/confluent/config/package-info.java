/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The YAML configuration model of the confluent named-service module: {@code SchemaRegistryClientFactoryConfig},
 * as deserialized from the proxy configuration by the proxy's strict parser. These classes are the Proxy
 * User-facing configuration contract; the factory implementation class is not.
 *
 * <p>Binding comes from the proxy's configuration parser, which is strict: an unknown key anywhere in the
 * service's configuration fails startup. Required keys are marked with {@code @JsonProperty(required = true)};
 * anything else defaults, and every default is documented on the record component. Cross-field and value
 * validation happens when the proxy starts — in the compact constructors of the records here and in the
 * factory's {@code create} — with failures reported as startup errors that name the offending key.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.confluent.config;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
