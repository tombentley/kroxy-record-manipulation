/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A schema fetched from the registry, compiled once (at fetch time, by a {@link SchemaCompiler} resolved
 * for the raw type) and immutable thereafter. Instances are immutable and safe to share across threads.
 *
 * <p>This is an <strong>open container</strong>: it knows nothing about the encodings it may carry.</p>
 * <ul>
 *   <li>{@link #rawSchemaType()} is the type string the registry reported, <em>verbatim</em> (e.g.
 *       {@code "AVRO"}, {@code "PROTOBUF"}). Consumers dispatch on this string — never on an enum;</li>
 *   <li>{@link #compiledAs(Class)} hands the opaque compiled artifact to the party that can read it (the
 *       compiling party, and whatever consumes that artifact — e.g. the validation helpers). Wrong or
 *       absent artifact type ⇒ {@link RegistryContentException} (permanent; fail closed).</li>
 * </ul>
 *
 * <p>An entry whose raw schema type had no compiler carries no artifact and is a content failure for every
 * consumer, naming the raw type — see {@link #unsupported}. Reachability problems are
 * {@code RegistryUnavailableException} (temporary) and never surface here; this class does no I/O.</p>
 *
 * <p>Compilation is a {@link SchemaCompiler}'s concern; {@link AvroSchemaCompiler} and
 * {@link JsonSchemaCompiler} are the built-ins (until format modules exist). See their javadoc for the
 * dialect default, the trailing-garbage and remote-{@code $ref} rules.</p>
 */
public final class SchemaEntry {

    private final int schemaId;
    private final String rawSchemaType;
    private final @Nullable Object compiled;

    private SchemaEntry(int schemaId, String rawSchemaType, @Nullable Object compiled) {
        this.schemaId = schemaId;
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType, "rawSchemaType");
        this.compiled = compiled;
    }

    /**
     * A placeholder for a schema type this project does not support (or for which no compiler is
     * registered); every consumer fails it with a content failure naming the raw type.
     * @param schemaId the registry id of the schema
     * @param rawSchemaType the schema type string the registry reported (never null)
     * @return the unsupported entry (never null)
     */
    public static SchemaEntry unsupported(int schemaId, String rawSchemaType) {
        return new SchemaEntry(schemaId, rawSchemaType, null);
    }

    /**
     * An entry carrying a compiled artifact — the product of a {@link SchemaCompiler} (or of any party
     * that compiles at fetch time).
     * @param schemaId the registry id of the schema
     * @param rawSchemaType the schema type string the registry reported, verbatim (never null)
     * @param compiled the opaque compiled artifact (never null)
     * @return the entry (never null)
     */
    public static SchemaEntry compiled(int schemaId, String rawSchemaType, Object compiled) {
        return new SchemaEntry(schemaId, rawSchemaType, Objects.requireNonNull(compiled, "compiled"));
    }

    /**
     * The registry id of the schema.
     * @return the id
     */
    public int schemaId() {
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
     * Whether this entry carries a compiled artifact. {@code false} for an {@link #unsupported unsupported}
     * entry — consumers should fail permanent, naming {@link #rawSchemaType()}.
     * @return true when a compiled artifact is present
     */
    public boolean isCompiled() {
        return compiled != null;
    }

    /**
     * The compiled artifact, read as {@code type} — the opaque payload produced by the compiling party.
     * @param <T> the artifact type the caller expects
     * @param type the artifact class (never null)
     * @return the artifact, cast to {@code type} (never null)
     * @throws RegistryContentException if the entry carries no artifact (unknown raw schema type), or the
     * artifact is not assignable to {@code type} — permanent; fail closed
     * @throws NullPointerException if {@code type} is null
     */
    public <T> T compiledAs(Class<T> type) {
        Objects.requireNonNull(type, "type must not be null");
        if (compiled == null) {
            throw new RegistryContentException("schema id " + schemaId + " is of type " + rawSchemaType
                    + ", which is not supported (no compiler for this schema type)");
        }
        if (!type.isInstance(compiled)) {
            throw new RegistryContentException("schema id " + schemaId + " (type " + rawSchemaType
                    + ") was compiled to " + compiled.getClass().getSimpleName()
                    + ", which is not " + type.getSimpleName());
        }
        return type.cast(compiled);
    }
}
