/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.net.URL;
import java.security.CodeSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A pure resolver over a <em>supplied</em> collection of compilers — no discovery, no
 * {@code ServiceLoader}, no Kroxylicious dependency, no I/O. The proxy runtime's plugin registry finds the
 * compiler plugins; the enumerating site instantiates them, de-duplicates by {@code Class}, and hands the
 * result here. This class validates the loaded set as a configuration: it fails the moment the set cannot
 * be used, naming the offenders, and is pure thereafter.
 *
 * <p>The checks, in order:</p>
 * <ul>
 *   <li><b>Contract violations</b> — a compiler reporting a null/blank raw type, a null tree type or a
 *       null/blank token is rejected naming its class (a broken plugin, not a data problem);</li>
 *   <li><b>Duplicate capability</b> — two loaded compilers for the same
 *       <em>(raw type, tree type)</em> pair, matched case-insensitively on the raw type, are rejected
 *       naming both classes <em>and code sources</em>. The same capability twice is not a deployment —
 *       it is a packaging mistake, and it fails startup rather than resolving at random;</li>
 *   <li><b>Token uniqueness</b> — two loaded compilers reporting the same {@link TreeType#name() token}
 *       from different classes are rejected naming both classes <em>and code sources</em>, enforced
 *       separately from capability duplicates: token names are unique across loaded compilers, so a
 *       {@code treeType:} in configuration can name exactly one flavor.</li>
 * </ul>
 *
 * <p>Different ecosystems co-exist: Jackson 2 and Jackson 3 both compile {@code JSON}; Avro generic and
 * Avro specific both compile {@code AVRO}. Duplicates of one ecosystem for one raw type are what fails.
 * Compilers reported more than once as the same {@code Class} are treated as one (the enumeration site
 * reports a class under both its simple and its fully qualified name; first wins).</p>
 *
 * <p>Instances are immutable and safe to share across threads. All returned collections are unmodifiable.</p>
 */
public final class SchemaCompilers {

    private static final Comparator<SchemaCompiler> ORDER = Comparator
            .comparing((SchemaCompiler c) -> c.rawSchemaType().toLowerCase(Locale.ROOT))
            .thenComparing(c -> c.treeType().name())
            .thenComparing(c -> c.getClass().getName());

    private final List<SchemaCompiler> all;
    private final Map<String, List<SchemaCompiler>> byRawType;

    /** (Lower-cased raw type, tree type) — the capability a compiler provides. */
    private record CapabilityKey(String rawType, TreeType treeType) {}

    private SchemaCompilers(List<SchemaCompiler> all) {
        this.all = List.copyOf(all);
        Map<String, List<SchemaCompiler>> byRaw = new HashMap<>();
        for (SchemaCompiler compiler : this.all) {
            byRaw.computeIfAbsent(compiler.rawSchemaType().toLowerCase(Locale.ROOT), k -> new ArrayList<>()).add(compiler);
        }
        Map<String, List<SchemaCompiler>> frozen = new HashMap<>();
        for (Map.Entry<String, List<SchemaCompiler>> entry : byRaw.entrySet()) {
            frozen.put(entry.getKey(), List.copyOf(entry.getValue()));
        }
        this.byRawType = Map.copyOf(frozen);
    }

    /**
     * Resolves a supplied collection of compilers into the immutable map, applying the contract, duplicate
     * capability and token-uniqueness checks.
     * @param compilers the loaded compilers, as enumerated by the plugin registry (never null; no null elements;
     *        may contain the same {@code Class} more than once — duplicates are collapsed)
     * @return the resolved, immutable resolver (never null)
     * @throws NullPointerException if {@code compilers} or any element is null
     * @throws IllegalStateException if the set cannot be used — a compiler violating the contract, a duplicate
     *         capability, or a shared token — naming the offending classes and their code sources
     */
    public static SchemaCompilers of(Collection<? extends SchemaCompiler> compilers) {
        Objects.requireNonNull(compilers, "compilers must not be null");
        List<SchemaCompiler> distinct = new ArrayList<>();
        for (SchemaCompiler compiler : compilers) {
            Objects.requireNonNull(compiler, "compilers must not contain null elements");
            checkContract(compiler);
            boolean seen = false;
            for (SchemaCompiler existing : distinct) {
                if (existing.getClass() == compiler.getClass()) {
                    seen = true;
                    break;
                }
            }
            if (!seen) {
                distinct.add(compiler);
            }
        }
        // Duplicate capability first — the more specific diagnostic. A duplicate capability always shares a
        // token; token uniqueness is enforced separately for the rest.
        Map<CapabilityKey, SchemaCompiler> byCapability = new HashMap<>();
        for (SchemaCompiler compiler : distinct) {
            CapabilityKey key = new CapabilityKey(compiler.rawSchemaType().toLowerCase(Locale.ROOT), compiler.treeType());
            SchemaCompiler previous = byCapability.putIfAbsent(key, compiler);
            if (previous != null) {
                throw new IllegalStateException("duplicate schema compiler capability: raw type '"
                        + compiler.rawSchemaType() + "' with tree type token '" + compiler.treeType().name()
                        + "' is provided by both " + describe(previous) + " and " + describe(compiler)
                        + " — remove one from the classpath");
            }
        }
        Map<String, SchemaCompiler> byToken = new HashMap<>();
        for (SchemaCompiler compiler : distinct) {
            SchemaCompiler previous = byToken.putIfAbsent(compiler.treeType().name(), compiler);
            if (previous != null && previous.getClass() != compiler.getClass()) {
                throw new IllegalStateException("duplicate schema compiler tree type: token '"
                        + compiler.treeType().name() + "' is reported by both " + describe(previous) + " and "
                        + describe(compiler) + " — token names are unique across loaded compilers");
            }
        }
        List<SchemaCompiler> sorted = new ArrayList<>(distinct);
        sorted.sort(ORDER);
        return new SchemaCompilers(sorted);
    }

    /**
     * All loaded compilers for {@code rawSchemaType} (matched case-insensitively), sorted by tree-type
     * token — empty when none is loaded, which is a configuration the caller turns into a permanent
     * failure naming the raw type, not an exception thrown here.
     * @param rawSchemaType the raw schema type, in any spelling (never null)
     * @return the compilers for the raw type, unmodifiable; empty when none is loaded (never null)
     * @throws NullPointerException if {@code rawSchemaType} is null
     */
    public List<SchemaCompiler> forRawType(String rawSchemaType) {
        Objects.requireNonNull(rawSchemaType, "rawSchemaType must not be null");
        return byRawType.getOrDefault(rawSchemaType.toLowerCase(Locale.ROOT), List.of());
    }

    /**
     * Every loaded compiler, in deterministic order (raw type, token, class) — for the startup log and for
     * enumerating the flavors a raw type can be validated against.
     * @return all loaded compilers, unmodifiable (never null)
     */
    public List<SchemaCompiler> all() {
        return all;
    }

    private static void checkContract(SchemaCompiler compiler) {
        String rawType = checkNonNull(compiler.rawSchemaType(),
                "schema compiler " + describe(compiler) + " reports a null rawSchemaType()");
        if (rawType.isBlank()) {
            throw new IllegalStateException(
                    "schema compiler " + describe(compiler) + " reports a blank rawSchemaType()");
        }
        TreeType treeType = checkNonNull(compiler.treeType(),
                "schema compiler " + describe(compiler) + " reports a null treeType()");
        String token = checkNonNull(treeType.name(),
                "schema compiler " + describe(compiler) + " reports a null tree type token");
        if (token.isBlank()) {
            throw new IllegalStateException(
                    "schema compiler " + describe(compiler) + " reports a blank tree type token");
        }
    }

    private static <T> T checkNonNull(@Nullable T value, String message) {
        if (value == null) {
            throw new IllegalStateException(message);
        }
        return value;
    }

    /**
     * One-line human description of a compiler: its class and its code source — e.g.
     * {@code com.acme.JsonSchemaCompiler (code source: file:/opt/proxy/lib/acme.jar)}. Used by this class's
     * diagnostics and by enumerating sites (the registry client's startup log) so both name a compiler the
     * same way. Never carries control characters beyond what a class name or a code-source URL can carry;
     * intended for logs and failure messages.
     * @param compiler the compiler to describe (never null)
     * @return the description (never null)
     * @throws NullPointerException if {@code compiler} is null
     */
    public static String describe(SchemaCompiler compiler) {
        Objects.requireNonNull(compiler, "compiler must not be null");
        return describe(compiler.getClass());
    }

    private static String describe(Class<?> type) {
        return type.getName() + " (code source: " + codeSourceOf(type) + ")";
    }

    private static String codeSourceOf(Class<?> type) {
        try {
            CodeSource source = type.getProtectionDomain() == null ? null : type.getProtectionDomain().getCodeSource();
            URL location = source == null ? null : source.getLocation();
            return location == null ? "<unknown code source>" : location.toString();
        }
        catch (SecurityException e) {
            return "<unknown code source>";
        }
    }
}
