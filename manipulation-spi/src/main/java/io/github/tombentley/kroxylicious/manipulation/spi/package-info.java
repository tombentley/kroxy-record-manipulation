/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The plugin contracts of the record manipulation filter, as three covered packages that together form
 * the frozen SPI surface:</p>
 * <ul>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.spi.record} — the record-scope contract: one
 *       record in, one outcome out;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.spi.payload} — the payload-scope contract:
 *       one record member in, one record member out, bytes as the currency of the seam;</li>
 *   <li>{@code io.github.tombentley.kroxylicious.manipulation.spi.error} — the failure model both scopes
 *       share: the categorisation channel and the sealed {@code TransformException} hierarchy.</li>
 * </ul>
 *
 * <p>The covered contract is this package tree wherever it lives, not any module layout; see the project's
 * SPI-compatibility policy ({@code docs/spi-compatibility.adoc}).</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.spi;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
