/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Types shared between the record edit model and the wire encoder — the machinery both sides of the
 * {@code manipulation-core} / {@code manipulation-filter} boundary need: the member-edit state machine
 * ({@link io.github.tombentley.kroxylicious.manipulation.core.internal.MemberEdits}), the canonical buffer form
 * behind the buffer-view contract ({@link io.github.tombentley.kroxylicious.manipulation.core.internal.BufferViews})
 * and the timestamp-transform discriminator
 * ({@link io.github.tombentley.kroxylicious.manipulation.core.internal.TimestampMode}).
 *
 * <p>Internal to the project: public only to be reachable across the module boundary. These types are not part of
 * the plugin-facing contract, are never covered by the SPI-compatibility policy, and may change or disappear in
 * any release. Plugins must not reference them; the plugin build enforces this with an ImportControl check, and
 * the same rule applies to plugins built outside this repository.</p>
 *
 * <p>The package exists because the edit model (covered) and the engine (host-only) both need the same state
 * and the same canonical-buffer helpers, and duplicating them would fork the edit semantics and the
 * buffer-view contract.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.internal;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
