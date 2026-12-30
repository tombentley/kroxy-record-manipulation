/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p><b>Audience and coverage.</b> This package is covered by the SPI-compatibility policy (it is part of
 * {@code manipulation.core.**}, minus the {@code core.internal} carve-out): from the freezing release, evolution
 * is additive-only. It is plugin-facing by audience — a selection library plugin authors compile against —
 * although nothing outside this repository is expected to link against it directly.</p>
 *
 * <p>Format-agnostic path selection for the record manipulation filter.</p>
 *
 * <h2>What this is for</h2>
 * <p>Path-based features (masking, field-level encryption, domain validation) address positions inside a
 * payload tree with a <em>selector</em> — {@code $.card.number}, {@code $..cvv}, {@code $.a[*].b}. This package
 * is the one place the selector grammar, the compiled program it parses to, the RFC 6901 locator produced for
 * a match and the depth cap applied when walking a tree are specified, compiled and tested. Format bindings
 * (Avro, Protobuf, JSON) own the walk over their own trees; this package owns selecting positions and naming
 * them, and nothing else — it depends on nothing but the JDK.</p>
 *
 * <h2>The pieces</h2>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram} — a compiled selector,
 *       produced by {@code PathProgram.compile(String)}. Immutable, thread-safe, safe to share across records
 *       and threads. Compilation is a startup step: a malformed selector fails there, never per record.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.Segment} and
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.path.Selector} — the compiled segment
 *       sequence (the IR) a binding interprets while walking. Unstable; bindings and tests consume it, nobody
 *       renders it into configuration.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.Match} — the contract a binding
 *       delivers per matched position: the RFC 6901 locator of the position, the value at it, the position in
 *       the format's own terms, and a binding-defined {@code replace}. Accessors are {@code Object}-typed
 *       because the position type varies per position and this package cannot import a format; the binding
 *       pins the types in its own javadoc.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.Locator} — RFC 6901 JSON Pointer
 *       building, escaping and parsing. The locator carried by a match is unbounded; bounding happens at the
 *       sink that renders it, never here.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.DepthGuard} — the 1024-level container
 *       depth cap, enforced by every binding's walk, so all formats cap identically. Selection terminates
 *       structurally: the grammar has no recursion, no backreferences and no expressions, so a walk over a
 *       finite tree always terminates.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.path.PositionPredicate} — an internal
 *       accept/reject seam consulted before a match is delivered. Never null inside a compiled program; its
 *       existence is not a commitment that any predicate will ever ship.</li>
 * </ul>
 *
 * <h2>The dialect, in one breath</h2>
 * <p>An RFC 9535-flavoured static subset. {@code $} is the root; {@code .name} or {@code ['name']} selects a
 * member; {@code [n]} an array item; {@code *} any member/key/item; {@code ..} applies the following selector at
 * every depth. An RFC 6901 pointer (e.g. {@code /card/number}) is also accepted, naming exactly the positions it
 * names — a decimal token is an index, everything else a name. {@code #} is reserved and rejected everywhere in
 * this version. There are no filters, slices, unions, functions or scripts: a selector names addresses, never
 * computes values.</p>
 *
 * <p>Unspecified on purpose: everything about how a binding walks its tree, the order positions are delivered
 * in, and the binding-pinned types behind {@code Match#value()} and {@code Match#position()} — the binding's
 * javadoc is the contract for those — plus every behaviour not stated here.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.path;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
