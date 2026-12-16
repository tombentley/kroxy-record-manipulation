/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

/**
 * The built-in compiler for {@code AVRO}: parses the schema document with Avro's {@code Schema.Parser}
 * (a new parser per call — Avro schemas are not thread-safe to parse through a shared parser). The artifact
 * is an {@link Schema org.apache.avro.Schema}, effectively immutable once parsed and safe to share.
 */
public final class AvroSchemaCompiler implements SchemaCompiler {

    @Override
    public String rawSchemaType() {
        return "AVRO";
    }

    @Override
    public Object compile(int schemaId, String schemaText) {
        Objects.requireNonNull(schemaText, "schemaText must not be null");
        try {
            return new Schema.Parser().parse(schemaText);
        }
        catch (AvroRuntimeException e) {
            // not just SchemaParseException: bad field defaults, dangling references (Confluent's normal
            // `references` feature) and other resolution failures surface as AvroTypeException et al. — all
            // permanent content failures, so the client can negatively cache them rather than re-fetch per record
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a usable Avro schema: " + e.getMessage(), e);
        }
    }
}
