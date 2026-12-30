/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The built-in payload-scope conformance step: {@link io.github.tombentley.kroxylicious.manipulation.validation.SchemaValidation} —
 * enforces that a member's carried tree conforms to the schema resolved for it, against the artifact carried
 * end-to-end on the payload. Never edits a member; on success the member is returned reference-identical.
 *
 * <p>Contract notes for Proxy Users and plugin developers:</p>
 * <ul>
 *   <li>The step expects a {@code Payload.Tree} a resolving step and a read step produced
 *       ({@code SchemaResolution → ReadAvro/ReadJson → …}), with the resolved schema entry riding the tree
 *       ({@code Payload#resolvedSchema()}). A member that was not resolved fails permanently with a message
 *       naming the missing resolving step; bytes or pre-parse members fail naming the missing read step.</li>
 *   <li>Absent members ({@code Payload.Null}) pass through reference-identical without inspection — tombstones
 *       transit by default; failing them is opt-in by composing a {@code FailOnNull} gate in the pipeline.
 *       Zero-byte members ({@code Payload.Empty}) are not conformant and fail with a
 *       {@code SchemaConformanceException}.</li>
 *   <li>Failure categorisation: non-conformance and missing/foreign carried schemas are permanent
 *       ({@code SchemaConformanceException} for non-conformance, {@code PermanentTransformException} for a
 *       mis-wired or foreign member); the step never talks to a registry — the carried entry is
 *       authoritative. Non-conformance is reported as a capped, bounded problem list — never as a registry
 *       content failure.</li>
 *   <li>Validation is by the carried entry only, per member; {@code treeType} pins the flavor to validate
 *       against (matched case-insensitively against the flavors the member's entry carries), and is
 *       optional — absent a pin, a member whose entry carries exactly one flavor validates against it; an
 *       entry carrying more than one fails permanently naming them.</li>
 *   <li>The step performs no parsing and no registry I/O — the entry rides the payload, and the artifact's
 *       tree-typed check ({@code PayloadValidatingParser#validate}) is all that runs.</li>
 * </ul>
 *
 * <p>This module is internal to the project: it may change in any release. It is not covered by the
 * SPI-compatibility policy and nothing here should be linked against from outside this repository.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.validation;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
