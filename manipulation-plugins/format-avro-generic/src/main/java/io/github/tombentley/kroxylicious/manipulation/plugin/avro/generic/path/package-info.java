/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The Avro (generic data) binding for path selection.
 *
 * <h2>What this is for</h2>
 * <p>This package is the per-format binding of {@code manipulation.core.path} to Avro generic data: it owns
 * the schema-context walk over a generic datum tree, consumes the compiled program produced by
 * {@code PathProgram.compile(String)} and delivers the core's {@code Match} contract for every position the
 * program selects. The grammar, the compiler, the locator builder and the depth cap live in the core;
 * nothing about selection is re-implemented here — this package only knows how to walk a
 * record/array/map tree against its {@link org.apache.avro.Schema} and how a position is named and
 * replaced. It also owns the schema-enumeration mode ({@code AvroSchemaEnumeration}), which walks the type
 * graph of a schema rather than a datum and answers whether a program can ever select a position — the
 * engine behind zero-candidate gating — and what that candidate set is
 * ({@code AvroSchemaEnumeration#candidateSchemas}): the position schemas, union branches expanded, that a
 * selector could match, for compile-time callers such as domain-check compilation.</p>
 *
 * <h2>The pinned types</h2>
 * <ul>
 *   <li>{@code Match#value()} is the value at the position in the Avro generic tree, by reference — not a
 *       copy. Retaining it is safe; mutating it mutates the tree. It may be {@code null}: Avro has no null
 *       wrapper node, so a nullable position holding null carries the Java {@code null} as its value (a
 *       present null <em>is</em> a position).</li>
 *   <li>{@code Match#position()} is the {@link org.apache.avro.Schema} of the slot the position occupies —
 *       a record field's declared schema, an array's element schema, a map's value schema, or the root
 *       schema. For a union-typed slot it is the union schema itself, never the branch the current value
 *       belongs to; logical types (e.g. decimal) are visible on it.</li>
 *   <li>{@code Match#locator()} is the RFC 6901 locator of the position: record field names and map keys
 *       (raw, escaped by the core per RFC 6901) and array indices in decimal. {@code ""} is the root.
 *       Unions contribute no segment — Avro's tree carries no union wrapper. Avro permits duplicate map
 *       keys on the wire (the reader keeps the last), so a locator through such keys is ambiguous —
 *       documented, not detected.</li>
 *   <li>{@code Match#replace(Object)} splices into the tree in place: a record field at its position, an
 *       array element at its index, a map value at its key. The root has no parent to splice into — a root
 *       replacement is carried by the walk itself and returned from
 *       {@code AvroPathBinding.forEachMatch}. Any value is accepted, {@code null} included (Avro's null
 *       value is the Java {@code null}); conforming to the position's schema is the caller's job — nothing
 *       is validated here, and the re-encode downstream fails closed on a non-conforming tree.</li>
 * </ul>
 *
 * <h2>Presence and the conforming-tree precondition</h2>
 * <p>Absent positions are never matched and never counted. Every schema-declared record field is a position
 * — the reader materialises all of them — including one whose value is {@code null}; a map key absent from
 * the datum, and an out-of-range array index, are no positions. The tree must conform to the schema the
 * walk is handed: the walk's behaviour on a non-conforming tree is unspecified (it may skip positions or
 * throw). Callers that parse first (the registry-artifact flow) walk only trees their parser already
 * validated.</p>
 *
 * <p>The core's depth cap ({@code DepthGuard.MAX_DEPTH}, 1024) is enforced at every child expansion; a
 * datum nested deeper than that fails the walk with {@code PathTooDeepException}, identically to every
 * other binding. The schema enumeration needs no depth cap — its visited set terminates it on recursive
 * schemas.</p>
 *
 * <p>Unspecified on purpose: everything about delivery order beyond field declaration order, array index
 * order and the datum {@code Map}'s iteration order (which callers must not rely on across encodings), the
 * match object's identity, and anything not stated here — see {@code AvroPathBinding}'s and
 * {@code AvroSchemaEnumeration}'s javadoc for the walk contracts.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
