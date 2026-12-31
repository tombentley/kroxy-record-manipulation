/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The general-purpose steps shipped with the filter, in two groups — composition and flow, and utilitarian.
 * The taxonomy is deliberate; it lives here and in the module README, not in package splits.
 *
 * <h2>Composition and flow</h2>
 * <ul>
 *   <li>{@link ApplyTo} — the record-scope-to-payload-scope bridge: apply one nested payload-scope step to
 *       a {@code recordMember} ({@code recordKey}, {@code recordValue} or {@code headersWithKey(<name>)}).</li>
 *   <li>{@link Chain} — run payload-scope steps in configured order on one member; chain-in-chain is
 *       refused at startup.</li>
 *   <li>{@link OnError} — absorb a standing failure (permanent, or any) by applying a substitution edit.</li>
 *   <li>{@link FailOnNull}, {@link RemoveMemberOnNull}, {@link SynthesizeIfNull} — the presence gates: fail,
 *       clear or synthesize the absent member (zero-byte members opt-in); everything else passes through
 *       reference-identical.</li>
 * </ul>
 *
 * <h2>Utilitarian</h2>
 * <ul>
 *   <li>{@link InjectHeader} — stamp a statically configured header onto every matched record.</li>
 *   <li>{@link SchemaValidation} — enforce that a member's carried tree conforms to the schema resolved for
 *       it, against the artifact the resolving step carried — never talks to a registry, never edits a member.</li>
 * </ul>
 *
 * <p>Also here: {@link RecordMemberTarget} — the one member-target grammar ({@code recordKey},
 * {@code recordValue}, {@code headersWithKey(<name>)}) that {@code ApplyToConfig} binds {@code recordMember(s)}
 * keys to; keywords are case-insensitive, the argument exact and case-sensitive, and the argument may not
 * contain parentheses. The YAML-bound configuration records live in the {@code .config} subpackage — one
 * {@code <Plugin>Config} per plugin; they are the Proxy User-facing configuration contract, while these
 * implementation classes are not — building under the aggregator's plugin boundary.</p>
 *
 * <p>Built-ins are <em>configured, not linked against</em>: Proxy Users reference them by implementation name in
 * the proxy configuration, and nothing outside this repository consumes their Java types. This module is
 * internal to the project, not covered by the SPI-compatibility policy, and may change in any release.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
