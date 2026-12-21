/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The plugins shipped with the filter: small, genuinely useful record-scope steps a Proxy User can
 * configure alongside the framework's own steps, the {@link Chain} composite payload-scope step used to
 * compose payload-scope plugins on one record member, and the three presence gates
 * ({@link FailOnNull}, {@link RemoveMemberOnNull}, {@link SynthesizeIfNull}) — the composition mechanism
 * for member-presence policy.
 *
 * <p>In one line each:</p>
 * <ul>
 *   <li>{@link InjectHeader} — stamp a statically configured header onto every matched record, against the
 *       headers as accumulated so far in the pipeline ({@code replace}: first | last | none;
 *       {@code whenAbsent}: noop | addFirst | addLast).</li>
 *   <li>{@link OnError} — absorb a pending failure reported by an earlier step (permanent, or any) by applying a
 *       substitution edit ({@code clearKey} / {@code clearValue} / {@code clearHeaders}); steps after it observe
 *       the substituted record, not the failure.</li>
 *   <li>{@link Chain} — run payload-scope steps in configured order on one record member; the first failure
 *       aborts the member with chain-step attribution; a chain may not contain another chain.</li>
 *   <li>{@link FailOnNull} — a presence gate: fail the member whose presence case matches its {@code match} set
 *       (the absent member by default, zero-byte members opt-in), passing every other member through unchanged.</li>
 *   <li>{@link RemoveMemberOnNull} — a presence gate: end the member as absent ({@code Result.Clear}) when its
 *       presence case matches its {@code match} set; the enclosing bridge maps that kind-aware.</li>
 *   <li>{@link SynthesizeIfNull} — a presence gate: synthesize a configured ({@code utf8}/{@code base64}/{@code hex})
 *       value for the absent member; every other member passes through unchanged.</li>
 * </ul>
 *
 * <p>Built-ins are <em>configured, not linked against</em>: Proxy Users reference them by implementation name in
 * the proxy configuration, and nothing outside this repository consumes their Java types. This module is
 * internal to the project, not covered by the SPI-compatibility policy, and may change in any release.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugins;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
