/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The Confluent Schema Registry validation plugin and its named service factory.
 *
 * <p>What this package contains:</p>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schemaregistry.SchemaRegistryValidate} —
 *       a payload-scope plugin, nested in an {@code ApplyTo} step targeting {@code recordKey} and/or
 *       {@code recordValue}, that fails members whose payloads are not Confluent-framed and conforming to the
 *       schema registered under the framed id. It never edits a record; on success it returns the member
 *       reference-identical.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schemaregistry.SchemaRegistryClientFactory} —
 *       the named service that creates the {@code SchemaRegistryClient} the plugin consumes: URL handling,
 *       HTTP Basic credentials, cache tuning and filter-wide compiler wirings ({@code compilerDefaults}),
 *       all validated at startup.</li>
 * </ul>
 *
 * <p>Contract notes for Proxy Users and plugin developers:</p>
 * <ul>
 *   <li>Validation is by schema <em>id</em> only; the plugin does not look up subjects or topics and does not
 *       check that an id is registered for a particular subject.</li>
 *   <li>Absent members ({@code Payload.Null}) pass through reference-identical without inspection — tombstones
 *       transit by default; failing them is opt-in by composing a {@code FailOnNull} gate in the pipeline.
 *       Zero-byte members ({@code Payload.Empty}) are not conformant and fail with a
 *       {@code SchemaConformanceException}.</li>
 *   <li>Failure categorisation: framing absence, non-conformance, unknown (404) or unusable registry content,
 *       unsupported schema types and non-404 4xx are permanent; an unreachable registry, timeouts and 5xx are
 *       temporary. Non-conformance is reported as a {@code SchemaConformanceException} (permanent) carrying the
 *       capped, bounded problem list — never as a registry content failure.</li>
 *   <li>The schema-registry client is a named service shared per filter definition: one HTTP cache, one
 *       compile path, one set of failure types, shared by every step that resolves the service.</li>
 *   <li>Compiler wirings bind at two scopes: filter-wide on the service's own configuration ({@code compilerDefaults}),
 *       and per-step on a step's configuration (a sibling of {@code service:}, the same {@code {plugin, config}}
 *       shape, bound the same way at parse time). At each scope, every entry is validated against the loaded
 *       compilers — an entry naming no loaded compiler, or two entries resolving to the same compiler, fails
 *       startup naming the entry and the loaded names — and each bound wiring is initialised exactly once per
 *       scope before first use: {@code initialize(config)} produces the opaque, value-equal wiring token,
 *       {@code create(token)} the compiling instance; the enumerated instance is never used for work. A step
 *       entry replaces the filter-wide entry for the same compiler <em>wholesale</em> (unrestated fields take
 *       the built-in defaults — no field merging); compilers the step does not name keep the filter-wide
 *       wiring; other compilers' filter-wide wirings are untouched. Both scopes initialise bound wirings
 *       through one shared code path, so identical configurations bound in two scopes produce equal wiring
 *       tokens. The
 *       client holds the filter-wide wirings read-only and exposes each bound configuration to steps
 *       ({@code SchemaRegistryClient.compilerWiring(String)}, keyed by every name the runtime reported for
 *       the bound compiler); this plugin consumes the built-in Avro compiler's <em>effective</em> wiring —
 *       step binding if any, else filter-wide, else none — at its own configure time (translating
 *       {@code preFlightWalk} to {@code ParseOptions.formatLimits}); the tokens never leave the client. A
 *       compiler with no bound entry in any scope is used as-is — initialisation is not called.</li>
 * </ul>
 *
 * <p>This module is internal to the project: it may change in any release. It is not covered by the
 * SPI-compatibility policy and nothing here should be linked against from outside this repository.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
