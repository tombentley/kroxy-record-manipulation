/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import java.util.Objects;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

/**
 * The built-in compiler for {@code AVRO}: parses the schema document with Avro's {@code Schema.Parser}
 * (a new parser per call — Avro schemas are not thread-safe to parse through a shared parser). The artifact
 * is an {@link Schema org.apache.avro.Schema}, effectively immutable once parsed and safe to share.
 *
 * <p>Transitional: this is the legacy compiler, relocated when the framing module dropped Avro. The Avro
 * format plan recasts it — its artifact becomes a {@code PayloadParser<Object>} bound to the strict
 * allocation-free pre-flight walk (item budget, max nesting depth) rather than a raw {@code Schema}. The
 * compilation contract, the {@code AVRO} raw type and the {@code avro-generic} tree token are stable across
 * that recast; nothing else here is.</p>
 */
@Plugin(configType = AvroSchemaCompilerConfig.class)
public final class AvroSchemaCompiler implements SchemaCompiler {

    /**
     * Creates the compiler (created by the plugin framework).
     */
    public AvroSchemaCompiler() {
    }

    @Override
    public String rawSchemaType() {
        return "AVRO";
    }

    @Override
    public TreeType treeType() {
        return TreeType.AvroGeneric.INSTANCE;
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        Objects.requireNonNull(schemaText, "schemaText must not be null");
        try {
            return new Schema.Parser().parse(schemaText);
        }
        catch (AvroRuntimeException e) {
            // not just SchemaParseException: bad field defaults, dangling references (Confluent's normal
            // `references` feature) and other resolution failures surface as AvroTypeException et al. — all
            // permanent content failures, so the client can record them per (id, flavor) at fetch time
            throw new RegistryContentException(
                    "schema " + key.describe() + " is not a usable Avro schema: " + e.getMessage(), e);
        }
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        if (!(boundConfig instanceof AvroSchemaCompilerConfig)) {
            throw new IllegalArgumentException(
                    "AvroSchemaCompiler expects an AvroSchemaCompilerConfig, got: " + boundConfig);
        }
        return new AvroWiring();
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        if (!(initialization instanceof AvroWiring)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        return new AvroSchemaCompiler();
    }

    private record AvroWiring() implements CompilerInitialization {}
}
