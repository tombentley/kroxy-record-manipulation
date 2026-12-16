/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * SDK helpers for plugin developers: shared types the manipulation filter and the built-in plugins
 * build on, so third-party plugins can reuse the same grammars and spellings instead of re-inventing
 * them. Not frozen; see the project's SPI-compatibility policy.
 *
 * <p>What this package contains today:</p>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget} — the one grammar
 *       for selecting a record member: the key, the value, or every header with a given name.
 *       Configuration keys across the project bind to this type ({@code recordMember} once, or
 *       {@code recordMembers} as a list), so a plugin that targets record members does not define its
 *       own spelling.</li>
 * </ul>
 *
 * <p>The grammar, in full:</p>
 * <pre>{@code
 * recordKey                 # the record's key
 * recordValue               # the record's value
 * headersWithKey(<name>)    # EVERY header with this name, including null-valued ones
 * }</pre>
 * <ul>
 *   <li>Keywords are case-insensitive; the {@code <name>} argument is exact, case-sensitive and
 *       parenthesis-free (an empty name is rejected).</li>
 *   <li>The type round-trips through JSON exactly as spelled: the two-level envelope is a generic
 *       {@code IDENT} or {@code IDENT(args)} parsed once, plus a per-function table with arity and
 *       argument rules. Adding a function later (for example a regex matcher) extends the table, never
 *       the envelope.</li>
 *   <li>Binding is strict: an unknown keyword, a blank name, extra arguments or an empty
 *       {@code recordMembers} list fail configuration-time validation, not the first record.</li>
 *   <li>Targets are immutable value types; equality is by kind and argument. They are safe to share
 *       between threads.</li>
 * </ul>
 *
 * <p>This module is <em>not</em> part of the frozen SPI surface: it may change in any release,
 * including in ways that break its consumers, and it is deliberately unpinned by the SPI-compatibility
 * policy. Consumers that need the grammar should declare a normal-scope dependency on
 * {@code manipulation-sdk} and track the project's release notes.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.sdk;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
