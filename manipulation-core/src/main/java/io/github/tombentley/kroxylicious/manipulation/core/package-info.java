/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The published surface of the record manipulation filter: the plugin contracts, the vocabulary they are
 * written in and the model the engine operates — organised by topic, one common prefix per module, mixed kinds
 * within a topic, and a topic-scoped audience statement in each package.</p>
 *
 * <p>The covered packages (covered by the SPI-compatibility policy, except the {@code core.internal}
 * carve-out):</p>
 * <ul>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.record} — the record topic: the record-scope
 *       contract (one record in, one outcome out) and the views/edit model both contracts are written over;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.payload} — the payload-scope contract:
 *       one record member in, one record member out, bytes as the currency of the seam;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.error} — the failure topic: the
 *       categorisation channel both scopes share, the sealed {@code TransformException} hierarchy, the
 *       payload-fault outcomes and the registry-client failure types;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.schema} — the schema topic: the shared
 *       model a registry serves (typed ids, tree types, the compiler extension point, the entry an
 *       artifact travels as);</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.service} — the named-service contract,
 *       {@code ServiceFactory}, through which plugins obtain shared, filter-scoped resources;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.core.path} — the path-selection library:
 *       the compiled selector grammar, RFC 6901 locators and the {@code Match} API every path-based
 *       feature consumes.</li>
 * </ul>
 *
 * <p>{@code io.github.tombentley.kroxylicious.manipulation.core.internal} is never covered and never
 * plugin-facing: public only to cross the module boundary between the edit model and the wire engine in
 * {@code manipulation-filter}. Plugins must not reference it.</p>
 *
 * <p>The covered contract is this package tree wherever it lives, not any module layout; see the
 * project's SPI-compatibility policy ({@code manipulation-docs/spi-compatibility.adoc}).</p>
 *
 * <p>The proxy supplies the Kroxylicious artifacts at run time: {@code kroxylicious-identity-api} is a {@code provided}
 * dependency of this module, and nothing here may reference proxy implementation classes.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
