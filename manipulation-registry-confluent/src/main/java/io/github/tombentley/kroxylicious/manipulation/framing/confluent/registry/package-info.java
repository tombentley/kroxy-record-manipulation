/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The registry client and the named-service factory that creates it: fetches schemas by id over HTTP(S),
 * compiles them at fetch time — once per loaded compiler for the raw type — and caches them, coalescing
 * concurrent callers for one id onto a single fetch.
 *
 * <p>The client performs no discovery: the compilers are supplied as a resolved {@code SchemaCompilers} by the
 * caller — the named-service factory in this package
 * ({@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClientFactory}),
 * which enumerates the runtime's plugin registry, validates the loaded set and binds the filter-wide
 * {@code compilerDefaults} at startup. Wire ids stay {@code int} on every API; typed ids are minted at the
 * fetch seam. The compile model — the entry carrying per-flavor outcomes, and the per-(id, flavor) negative
 * outcome — lives in {@code manipulation-core}:
 * {@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry SchemaEntry},
 * {@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers SchemaCompilers}. The
 * failure types are {@code schema.model.exception}: {@code RegistryContentException} (permanent),
 * {@code RegistryUnavailableException} (temporary), {@code SchemaNotFoundException} (permanent, own type).</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
