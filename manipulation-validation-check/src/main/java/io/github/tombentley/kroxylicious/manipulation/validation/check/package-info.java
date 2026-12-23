/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The check engine for business-domain validation: the neutral value model, the check SPI, the CEL backend,
 * and the problem assembly. One engine for every format; format bindings (Avro, Protobuf, JSON) live in the
 * format modules and depend on this one — never the reverse, and this package never imports a format.
 *
 * <h2>What this is for</h2>
 * <p>A Proxy User declares, per payload member, a list of validation entries — {@code {path, check, message}} —
 * and every position the entry's path selects is evaluated against the check. The check is a boolean predicate
 * written in CEL. If it does not hold, the member fails permanently with a
 * {@link io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException} carrying one
 * {@link io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem} per failing entry
 * (capped at {@code ParseOptions.MAX_PROBLEMS}) whose message is the entry's <em>static configured message</em>,
 * verbatim — the expression can never contribute to a failure message, mechanically. This package owns the
 * model, the engine and the assembly; the format plugins own walking their trees and throwing the exception.</p>
 *
 * <h2>The pieces</h2>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue} — the neutral,
 *       lossless-or-fails value model. Unselected data is never converted.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.CheckContext} — what a check
 *       sees: the position locator, the binding-pinned position token, the converted value, and the whole
 *       converted document ({@code this}).</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.CheckOutcome} — sealed:
 *       {@code Pass} / {@code Fail(staticDetail)}. A boolean cannot carry a static detail; the sealed carrier
 *       lets a richer outcome be added without a wire break later.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.Check} — the engine SPI.
 *       Format- and engine-agnostic; one implementation exists ({@code CelCheck}).</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationEntry} — one bound
 *       entry: compiled selector, check source (4 KiB UTF-8 cap), static message, code, multiplicity
 *       ({@code minMatches} required, {@code maxMatches} optional).</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.CompiledValidation} — the
 *       per-artifact compilation of an entry: one CEL program per candidate position-type signature (or one
 *       untyped program), built at artifact-build time, never per record. Zero candidates under the schema is
 *       {@link io.github.tombentley.kroxylicious.manipulation.validation.check.ZeroCandidatePositionsException}
 *       — the artifact is poisoned. A candidate the predicate cannot type-check against is an uncheckable
 *       branch (excluded, never an error); a configuration failure only when <em>no</em> candidate compiles.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.validation.check.ProblemCollector} — problem
 *       assembly: at most one cardinality problem per entry (locator {@code ""}), one problem per failing
 *       check per position, capped at {@code ParseOptions.MAX_PROBLEMS}, cardinality problems first,
 *       configuration order within each class.</li>
 * </ul>
 *
 * <h2>Compilation and failure semantics</h2>
 * <p>Checks compile at artifact-build time (or plugin-init for the untyped JSON mode), never per record:
 * the per-record path is conversion + evaluation only. A compilation failure is a configuration failure naming
 * the issues — never a mid-traffic surprise. Evaluation never throws: an engine exception, a non-boolean
 * result or an internal mismatch is a {@code Fail} with a static detail — CEL error messages can embed operand
 * text (map keys are payload content) and are never propagated into problems. The {@code this} and
 * {@code value} environment is typed per position-type signature; {@code Decimal} positions bind as
 * {@code double} (exact for {@code |v| < 2^53}, documented approximation) and {@code Date} as
 * {@code timestamp} at midnight UTC — CEL has neither type.</p>
 *
 * <h2>Threat model</h2>
 * <p>Trusted: the Proxy User's configuration, the classpath, the proxy runtime. Untrusted: record bytes, the
 * registry and its content. Values flow only into a closed expression engine — no I/O, no reflection, no
 * mutation of the record, RE2-backed regex, structurally terminating, bounded by the 4 KiB source cap and the
 * tree ceiling of the parser budget. A hostile producer can at worst fail the record permanently (fail
 * closed) or burn CPU proportional to the tree. Failure output carries code + locator + static message only —
 * never payload values.</p>
 *
 * <p>Unspecified on purpose: everything about which positions exist in a format's tree, how a binding maps
 * tree nodes to {@link io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue}, and what
 * the binding-pinned {@code position} token is — the binding's javadoc is the contract for those — plus every
 * behaviour not stated here.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.validation.check;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
