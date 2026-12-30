/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.util.Set;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

/**
 * Compiles a registry-served schema document into the artifact carried by {@link SchemaEntry} — the open
 * extension point of the schema model: a new registry schema type (a new compiler for AVRO, JSON, Protobuf,
 * XSD, …) is a registrant, not a code path. Implementations are plugins
 * ({@code @Plugin(configType = …)}), discovered by the proxy runtime's plugin registry and listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler};
 * this module performs no discovery itself, and resolves no configuration.
 *
 * <p>Obligations, by side of the seam:</p>
 * <ul>
 *   <li><b>{@link #rawSchemaType()}</b> — the raw schema type this compiler accepts, in the registry's
 *       canonical spelling ({@code "AVRO"}, {@code "JSON"}, …). Matched
 *       <strong>case-insensitively</strong> — registry spellings vary ({@code "AVRO"} vs {@code "avro"}).
 *       It is never an enum; dispatch on it belongs to the caller, not this module.</li>
 *   <li><b>{@link #treeType()}</b> — the tree ecosystem the artifact speaks; never null; value-semantic
 *       (see {@link TreeType}). One token per compiler implementation.</li>
 *   <li><b>{@link #compile(SchemaId, String)}</b> — called at fetch time, never at record time. The
 *       <em>failure contract is unrestricted</em>: implementations may throw whatever they throw, of any
 *       type — the caller (the registry client) wraps everything as a {@code RegistryContentException}
 *       before it can reach a record path, and negatively caches per (id, flavor). {@code key} identifies
 *       the schema for attribution in messages; {@code schemaText} is verbatim from the registry, never
 *       null, and may be attacker-controlled. Compilation must be <em>bounded</em> (a hostile document must
 *       not exhaust memory or CPU without limit), must perform <em>no I/O</em> and resolve nothing outside
 *       the supplied text (NFR-SEC-01 — a compiler that fetches a remote {@code $ref} is broken, not
 *       helpful), and the artifact must be effectively immutable once published and safe to share across
 *       threads. Implementations must be thread-safe — {@code compile} may be called concurrently for
 *       distinct entries.</li>
 *   <li><b>{@link #formatLimitKeys()}</b> — the namespaced {@code ParseOptions.formatLimits} keys this
 *       compiler honours when its artifacts parse (e.g. {@code avro.maxDeclaredItems}). Defaults to the
 *       empty set. Keys are checked at configure time against the limits the pipeline is given; {@code 0}
 *       disables a limit (per the {@code ParseOptions} contract).</li>
 *   <li><b>{@link #initialize(Object)}</b> — the first phase of the wiring contract (ADR 0021). Called at
 *       configure time, exactly once per bound wiring, before first use — and <em>never</em> for a compiler
 *       bound to no configuration, which runs on its built-in defaults paying nothing. Cheap, pure,
 *       validating: no I/O, no network, no filesystem, no mutable side effects; bad configuration fails
 *       startup here, not mid-flight. Returns the wiring token — opaque, immutable, value-equal (see
 *       {@link CompilerInitialization}).</li>
 *   <li><b>{@link #create(CompilerInitialization)}</b> — the second phase. Returns the compiling instance
 *       for a token this compiler produced; <em>never called with a foreign token</em> — the enumerator
 *       round-trips the exact token phase one produced. The enumerated instance is never used for work once
 *       wired; the returned instance carries the bound configuration.</li>
 * </ul>
 */
public interface SchemaCompiler {

    /**
     * The raw schema type this compiler accepts (e.g. {@code "AVRO"}, {@code "JSON"}), in the registry's
     * canonical spelling. Matched case-insensitively by whoever resolves compilers for a raw type.
     * @return the raw schema type (never null)
     */
    String rawSchemaType();

    /**
     * The tree ecosystem of the artifact {@link #compile(SchemaId, String)} produces; never null.
     * @return the tree type (never null)
     */
    TreeType treeType();

    /**
     * The namespaced {@code ParseOptions.formatLimits} keys this compiler's artifacts honour; empty by
     * default.
     * @return the supported format-limit keys (never null; may be empty)
     */
    default Set<String> formatLimitKeys() {
        return Set.of();
    }

    /**
     * Compiles the registry-served schema document into the artifact carried by the entry.
     *
     * <p>The failure contract is deliberately unrestricted — this method declares no throws clause. The
     * fetch-time caller wraps whatever is thrown as a {@code RegistryContentException} before it can reach
     * a record path; do not rely on exception types crossing this seam.</p>
     * @param key the registry id of the schema (used in messages; never null)
     * @param schemaText the schema document, verbatim from the registry (never null; may be attacker-controlled)
     * @return the compiled artifact (never null)
     */
    Object compile(SchemaId key, String schemaText);

    /**
     * First phase of the wiring contract (ADR 0021): validates and captures a bound configuration as a
     * value-equal token. Called at configure time, exactly once per wiring, before first use; never called
     * for a compiler with no bound configuration.
     * @param boundConfig the configuration bound to this compiler by the declaring site, strictly parsed by the
     *        proxy's config parser (never null)
     * @return the wiring token — opaque, immutable, value-equal (never null)
     * @throws RuntimeException if the configuration is invalid — fails startup, not a record path
     */
    CompilerInitialization initialize(Object boundConfig);

    /**
     * Second phase of the wiring contract (ADR 0021): builds the compiling instance for a token this
     * compiler produced.
     * @param initialization a token produced by this compiler's {@link #initialize(Object)} — never a foreign
     *        token, never null
     * @return the compiling instance (never null)
     */
    SchemaCompiler create(CompilerInitialization initialization);
}
