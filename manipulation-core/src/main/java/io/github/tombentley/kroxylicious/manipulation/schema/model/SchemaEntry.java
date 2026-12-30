/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

/**
 * A schema fetched from the registry, compiled at fetch time — once per loaded compiler for the raw type —
 * and immutable thereafter. Instances are immutable and safe to share across threads.
 *
 * <p>This is an <strong>open container</strong>: it knows nothing about the encodings it may carry.</p>
 * <ul>
 *   <li>{@link #rawSchemaType()} is the type string the registry reported, <em>verbatim</em> (e.g.
 *       {@code "AVRO"}, {@code "PROTOBUF"}). Consumers dispatch on this string — never on an enum;</li>
 *   <li>{@link #compiledAs(Class, TreeType)} hands the opaque compiled artifact for one <em>flavor</em> to
 *       the party that can read it — the compiling party, and whatever consumes that artifact (the
 *       validation plugin, the codecs). A flavor is a {@link TreeType}: the same raw type may be compiled
 *       for several tree ecosystems at fetch time (e.g. Jackson 2 and Jackson 3 for {@code JSON}), each
 *       with its own outcome, and a failure of one flavor never affects another's;</li>
 *   <li>Per-flavor outcomes are recorded at fetch time. A flavor that failed to compile is <em>recorded as
 *       failed</em> — its consumers get a {@link RegistryContentException} naming the raw type and the
 *       flavor, fail closed, while other flavors of the same id are served normally. A flavor with no
 *       outcome at all (no compiler was loaded for it) fails the same way;</li>
 *   <li>An {@linkplain #unsupported unsupported} entry — no compiler for the raw type — carries no flavors;
 *       every {@code compiledAs} call fails naming the raw type.</li>
 * </ul>
 *
 * <p>Reachability problems are {@code RegistryUnavailableException} (temporary) and never surface here;
 * this class does no I/O. Non-conformance of a payload against a compiled artifact is never typed here
 * either — that is the parse-and-check channel ({@code spi.payload.PayloadParser}), whose faults are not
 * registry content faults and are never cached.</p>
 */
public final class SchemaEntry {

    private final SchemaId schemaId;
    private final String rawSchemaType;
    /** TreeType → artifact; unmodifiable; non-null values only. */
    private final Map<TreeType, Object> artifacts;
    /** TreeType → the failure recorded at fetch time; unmodifiable; non-null values only. */
    private final Map<TreeType, RegistryContentException> failures;

    private SchemaEntry(SchemaId schemaId, String rawSchemaType, Map<TreeType, Object> artifacts,
                        Map<TreeType, RegistryContentException> failures) {
        this.schemaId = Objects.requireNonNull(schemaId, "schemaId");
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        this.artifacts = Collections.unmodifiableMap(artifacts);
        this.failures = Collections.unmodifiableMap(failures);
    }

    /**
     * An entry carrying its per-flavor outcomes, as collected at fetch time — each flavor either compiled
     * to an artifact or recorded its failure (the caller wraps whatever {@code compile} threw as a
     * {@link RegistryContentException} before recording it). A flavor appears in at most one of the two
     * maps.
     * @param schemaId the registry id of the schema (never null)
     * @param rawSchemaType the schema type string the registry reported, verbatim (never null)
     * @param outcomes the per-flavor artifacts; values are the compiled artifacts (never null); keys are the
     *        compiling flavors; may be empty
     * @param flavorFailures the per-flavor failures recorded at fetch time; values are the fetch-time
     *        {@link RegistryContentException}s (never null); a flavor here must not also appear in
     *        {@code outcomes}; may be empty
     * @return the entry (never null)
     * @throws NullPointerException if any argument, or any key or value within the maps, is null
     * @throws IllegalArgumentException if a flavor appears in both maps
     */
    public static SchemaEntry of(SchemaId schemaId, String rawSchemaType, Map<TreeType, ?> outcomes,
                                 Map<TreeType, ? extends RegistryContentException> flavorFailures) {
        Objects.requireNonNull(schemaId, "schemaId");
        Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        Objects.requireNonNull(outcomes, "outcomes");
        Objects.requireNonNull(flavorFailures, "flavorFailures");
        Map<TreeType, Object> artifacts = new HashMap<>();
        for (Map.Entry<TreeType, ?> entry : outcomes.entrySet()) {
            TreeType flavor = Objects.requireNonNull(entry.getKey(), "outcomes key");
            Object artifact = Objects.requireNonNull(entry.getValue(), "outcomes value for flavor " + flavor.name());
            artifacts.put(flavor, artifact);
        }
        Map<TreeType, RegistryContentException> failures = new HashMap<>();
        for (Map.Entry<TreeType, ? extends RegistryContentException> entry : flavorFailures.entrySet()) {
            TreeType flavor = Objects.requireNonNull(entry.getKey(), "flavorFailures key");
            RegistryContentException failure = Objects.requireNonNull(entry.getValue(),
                    "flavorFailures value for flavor " + flavor.name());
            if (artifacts.containsKey(flavor)) {
                throw new IllegalArgumentException(
                        "flavor " + flavor.name() + " has both a compiled artifact and a recorded failure");
            }
            failures.put(flavor, failure);
        }
        return new SchemaEntry(schemaId, rawSchemaType, artifacts, failures);
    }

    /**
     * An entry for a schema type this deployment has no compiler for: no flavors, every consumer fails
     * naming the raw type.
     * @param schemaId the registry id of the schema (never null)
     * @param rawSchemaType the schema type string the registry reported, verbatim (never null)
     * @return the unsupported entry (never null)
     */
    public static SchemaEntry unsupported(SchemaId schemaId, String rawSchemaType) {
        Objects.requireNonNull(schemaId, "schemaId");
        Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        return new SchemaEntry(schemaId, rawSchemaType, Map.of(), Map.of());
    }

    /**
     * The registry id of the schema.
     * @return the typed id (never null)
     */
    public SchemaId schemaId() {
        return schemaId;
    }

    /**
     * The schema type string the registry reported, verbatim (e.g. {@code "AVRO"}, {@code "JSON"},
     * {@code "PROTOBUF"}). Dispatch on this string; never on an enum.
     * @return the raw schema type (never null)
     */
    public String rawSchemaType() {
        return rawSchemaType;
    }

    /**
     * The flavors this entry carries an outcome for — compiled or recorded-as-failed; empty for an
     * {@linkplain #unsupported unsupported} entry.
     * @return the flavors, unmodifiable (never null)
     */
    public Set<TreeType> flavors() {
        HashSet<TreeType> flavors = new HashSet<>(artifacts.keySet());
        flavors.addAll(failures.keySet());
        return Collections.unmodifiableSet(flavors);
    }

    /**
     * The compiled artifact for {@code flavor}, read as {@code type} — the opaque payload produced by the
     * compiling party.
     * @param <T> the artifact type the caller expects
     * @param type the artifact class (never null)
     * @param flavor the tree ecosystem of the artifact (never null)
     * @return the artifact, cast to {@code type} (never null)
     * @throws RegistryContentException if the flavor recorded a compile failure at fetch time, or has no
     *         outcome at all (no compiler for this flavor), or the artifact is not assignable to
     *         {@code type} — permanent; fail closed
     * @throws NullPointerException if {@code type} or {@code flavor} is null
     */
    public <T> T compiledAs(Class<T> type, TreeType flavor) {
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(flavor, "flavor must not be null");
        RegistryContentException failure = failures.get(flavor);
        if (failure != null) {
            throw new RegistryContentException("schema " + schemaId.toString() + " (type " + rawSchemaType
                    + ") failed to compile for flavor " + flavor.name() + " at fetch time", failure);
        }
        Object artifact = artifacts.get(flavor);
        if (artifact == null) {
            throw new RegistryContentException("schema " + schemaId.toString() + " is of type " + rawSchemaType
                    + ", which has no " + flavor.name() + " flavor (no compiler for this schema type)");
        }
        if (!type.isInstance(artifact)) {
            throw new RegistryContentException("schema " + schemaId.toString() + " (type " + rawSchemaType
                    + ") compiled to " + artifact.getClass().getSimpleName() + " for flavor " + flavor.name()
                    + ", which is not " + type.getSimpleName());
        }
        return type.cast(artifact);
    }

    @Override
    public String toString() {
        return "SchemaEntry[" + schemaId.toString() + " " + rawSchemaType + "]";
    }
}
