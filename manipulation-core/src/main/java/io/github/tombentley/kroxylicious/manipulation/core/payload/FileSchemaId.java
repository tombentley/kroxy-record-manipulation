/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * An identity for a schema attached by configuration rather than fetched from a registry or read from a
 * frame: the content hash of the schema document, namespaced by the raw schema type it declares. Two files
 * with identical content share an identity — the path is never part of it — and a schema that moves between
 * paths keeps the same identity and the same codec tags.
 *
 * <p>The identity is derived from content, never supplied directly: the built-in file mode hashes the
 * document bytes with SHA-256 at configure time and mints the id.
 * {@code rawSchemaType} is the open dispatch token ({@code AVRO}, {@code JSON}, …), matched
 * case-insensitively against loaded compilers, never an enum.</p>
 *
 * <p>Value equality across JVMs is the contract; see {@link SchemaId}.</p>
 * @param rawSchemaType the raw schema type token the document declares — letters, digits, {@code .},
 *        {@code -}, {@code _}; never blank. Stored verbatim; dispatch
 *        is case-insensitive
 * @param sha256Hex the SHA-256 of the schema document's bytes, lower-case hex (64 characters)
 */
public record FileSchemaId(String rawSchemaType, String sha256Hex) implements SchemaId {

    private static final Pattern RAW_SCHEMA_TYPE = Pattern.compile("[A-Za-z0-9._-]+");
    private static final Pattern SHA_256_HEX = Pattern.compile("[0-9a-f]{64}");

    /**
     * Creates a file-mode identity.
     * @param rawSchemaType the raw schema type token (never null; see the type javadoc for the grammar)
     * @param sha256Hex the SHA-256 of the schema document's bytes, lower-case hex (never null)
     * @throws NullPointerException if either argument is null
     * @throws IllegalArgumentException if {@code rawSchemaType} is blank or carries characters outside the open
     *         token grammar, or {@code sha256Hex} is not 64 lower-case hex characters
     */
    public FileSchemaId {
        Objects.requireNonNull(rawSchemaType, "rawSchemaType must not be null");
        Objects.requireNonNull(sha256Hex, "sha256Hex must not be null");
        if (!RAW_SCHEMA_TYPE.matcher(rawSchemaType).matches()) {
            throw new IllegalArgumentException(
                    "rawSchemaType must be a printable open token (letters, digits, '.', '-', '_'), was: '"
                            + rawSchemaType + "'");
        }
        if (!SHA_256_HEX.matcher(sha256Hex).matches()) {
            throw new IllegalArgumentException(
                    "sha256Hex must be 64 lower-case hex characters (the SHA-256 of the schema document's bytes)");
        }
    }

    @Override
    public String toString() {
        return "FileSchemaId(" + rawSchemaType + "," + sha256Hex + ")";
    }
}
