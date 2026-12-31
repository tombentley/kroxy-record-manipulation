/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The JSON (Jackson {@code JsonNode}) binding for path selection.
 *
 * <h2>What this is for</h2>
 * <p>This package is the per-format binding of {@code manipulation.spi.path} to Jackson trees: it owns the
 * walk over a {@link com.fasterxml.jackson.databind.JsonNode}, consumes the compiled program produced by
 * {@code PathProgram.compile(String)} and delivers the SPI's {@code Match} contract for every position the
 * program selects. The grammar, the compiler, the locator builder and the depth cap live in the SPI; nothing
 * about selection is re-implemented here — this package only knows how to walk an object/array tree and how a
 * position is named and replaced.</p>
 *
 * <h2>The pinned types</h2>
 * <ul>
 *   <li>{@code Match#value()} is the matched {@link com.fasterxml.jackson.databind.JsonNode}, by reference —
 *       not a copy. Retaining it is safe; mutating it mutates the tree.</li>
 *   <li>{@code Match#position()} is a {@code Class&lt;? extends JsonNode&gt;} — the runtime class of the matched
 *       node (e.g. {@code TextNode.class}). JSON has no schema position types; the node class is the position
 *       identity. Consumers dispatching on node kind (e.g. the domain-validation conversion matrix) switch on
 *       this class.</li>
 *   <li>{@code Match#locator()} is the RFC 6901 locator of the position: object member names (raw, escaped by
 *       the core per RFC 6901) and array indices in decimal. {@code ""} is the root.</li>
 *   <li>{@code Match#replace(Object)} accepts a {@link com.fasterxml.jackson.databind.JsonNode} and splices it
 *       into the tree in place: an object member is replaced at its property (order preserved), an array element
 *       at its index. The root has no parent to splice into — a root replacement is carried out by the walk
 *       itself and returned from {@code JsonPathBinding.forEachMatch}. Any non-{@code JsonNode} argument is
 *       rejected with {@link IllegalArgumentException} before the tree is touched.</li>
 * </ul>
 *
 * <h2>Presence and duplicates</h2>
 * <p>An absent member is no position — it is never matched and never counted. A member present with a {@code
 * null}/{@code false}/{@code 0}/{@code ""} value <em>is</em> a position and is matched. Duplicate object member
 * names cannot arise from the trees this binding walks: the strict JSON codec rejects them at parse time, and a
 * programmatically built {@link com.fasterxml.jackson.databind.node.ObjectNode} cannot hold two members with the
 * same name.</p>
 *
 * <p>The SPI's depth cap ({@code DepthGuard.MAX_DEPTH}, 1024) is enforced at every container descent; a tree
 * nested deeper than that fails the walk with {@code PathTooDeepException}, identically to every other binding.</p>
 *
 * <p>Unspecified on purpose: everything about delivery order beyond document order, the match object's identity,
 * and anything not stated here — see {@code JsonPathBinding}'s javadoc for the walk contract.</p>
 *
 * <h2>Schema-document analyses</h2>
 * <p>This package also owns the best-effort analyses that read the raw schema <em>document</em> the compiled
 * artifact compiled ({@code JsonSchemaParser#schemaDocument()}): {@code SchemaDocuments} — the shared
 * primitives (the {@code type}/{@code enum}/{@code const} pinning, local-{@code $ref} resolution, the
 * {@code additionalProperties}/{@code unevaluatedProperties} rest-selection) — and
 * {@code JsonSchemaEnumeration}, which decides whether a compiled program could select at least one position in
 * <em>some</em> datum conforming to that document. Both over-approximate to "candidate" on every undecidable
 * construct: a zero answer is exact, and is used only for warnings. Neither class sees record bytes.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
