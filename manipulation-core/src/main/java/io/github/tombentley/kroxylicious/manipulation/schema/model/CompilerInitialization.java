/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

/**
 * Opaque, immutable <em>wiring identity</em> for a compiler and the configuration bound to it — the token
 * {@link SchemaCompiler#initialize(Object)} produces and {@link SchemaCompiler#create(CompilerInitialization)
 * create} consumes. A wiring is whatever the compiler needs to reconstitute its compiling instance; the
 * token is the only thing the enumerating site ever sees.
 *
 * <p>The contract is owned by ADR 0021 (services receive an initialization context; the enumerated-plugin
 * pattern); this module houses the type. The obligations:</p>
 * <ul>
 *   <li><b>Opaque</b> — no members, no accessors; the only party that can interpret a token is the compiler
 *       that produced it. Callers must never inspect, downcast or construct tokens.</li>
 *   <li><b>Immutable and thread-safe</b> after {@link SchemaCompiler#initialize(Object) initialize} returns;
 *       tokens cross threads at configure time.</li>
 *   <li><b>Value-equal</b> — two wirings bound with identical configuration from identical plugins produce
 *       equal tokens ({@link Object#equals(Object)} consistent with {@link Object#hashCode()}), and equality
 *       holds across JVMs for the same bound configuration. Tokens are typically records carrying the
 *       compiler's typed configuration. Value equality is what a later wiring memoisation will key on;
 *       no SPI signature moves when that lands.</li>
 * </ul>
 */
public interface CompilerInitialization {
}
