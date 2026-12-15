/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

/**
 * Compiles a schema for one raw schema type into the opaque artifact carried by {@link SchemaEntry}. This is
 * the open extension point of the registry package: a new registry schema type (Protobuf, XSD, OpenAPI, …) is
 * a registrant, not a code path.
 *
 * <p>{@link #rawSchemaType()} is matched against the type string the registry reported,
 * <strong>case-insensitively</strong> — registry spellings vary ({@code "AVRO"}, {@code "avro"},
 * {@code "Avro"}). It is never an enum and is never used for control flow inside this module; the caller
 * (the registry client, at fetch time) does the matching before compiling.</p>
 *
 * <p>Compilation happens at fetch time, not at record time: the compile-once/cache-forever property belongs
 * to the client, not to this interface. Implementations must be thread-safe — {@code compile} may be called
 * concurrently for distinct entries.</p>
 *
 * <p>The returned artifact is opaque to everyone but the compiling party: it travels inside {@link SchemaEntry}
 * and is read only through {@link SchemaEntry#compiledAs(Class)}. It must be effectively immutable once
 * published — entries are shared and read without synchronization.</p>
 */
public interface SchemaCompiler {

    /**
     * The raw schema type this compiler accepts (e.g. {@code "AVRO"}, {@code "JSON"}), in the registry's
     * canonical spelling. Matched case-insensitively by whoever resolves compilers for a raw type.
     * @return the raw schema type (never null)
     */
    String rawSchemaType();

    /**
     * Compiles the registry-served schema document into the artifact carried by the entry.
     * @param schemaId the registry id of the schema (used in messages)
     * @param schemaText the schema document, verbatim from the registry (never null)
     * @return the compiled artifact (never null)
     * @throws RegistryContentException if the document is unusable — unparseable, or fails to compile
     */
    Object compile(int schemaId, String schemaText) throws RegistryContentException;
}
