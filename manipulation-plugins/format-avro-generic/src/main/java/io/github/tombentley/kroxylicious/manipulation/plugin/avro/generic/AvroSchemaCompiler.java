/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.util.Objects;
import java.util.Set;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

/**
 * The built-in compiler for {@code AVRO}: parses the schema document with Avro's {@code Schema.Parser}
 * (a new parser per call — Avro schemas are not thread-safe to parse through a shared parser) and produces a
 * {@link AvroSchemaParser} — one object owning the strict pre-flight walk and the materialising read — which
 * the pipeline consumes as a {@code PayloadParser<Object>} head of a payload-scope step. The raw type
 * ({@code AVRO}) and the tree token ({@code avro-generic}) identify the flavor across releases.
 *
 * <p>The artifact is effectively immutable and safe to share across threads. Compilation happens at fetch
 * time, never at record time; failure messages carry the schema's id description only, never the schema text.
 * The artifact is wiring-neutral: one shared, compiled artifact honours whatever the parse call carries — no
 * configuration reaches it except through {@code ParseOptions.formatLimits} (the format-extraction plan,
 * §4.5/§4.7; the step consumes this wiring and translates {@code preFlightWalk} to
 * {@code formatLimits["avro.preFlightWalk"]} at configure time).</p>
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
    public Set<String> formatLimitKeys() {
        return Set.of("avro.maxDeclaredItems", "avro.preFlightWalk");
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        Objects.requireNonNull(schemaText, "schemaText must not be null");
        try {
            return new AvroSchemaParser(new Schema.Parser().parse(schemaText));
        }
        catch (AvroRuntimeException e) {
            // not just SchemaParseException: bad field defaults, dangling references (Confluent's normal
            // `references` feature) and other resolution failures surface as AvroTypeException et al. — all
            // permanent content failures, so the client can record them per (id, flavor) at fetch time
            throw new RegistryContentException(
                    "schema " + key.toString() + " is not a usable Avro schema: " + e.getMessage(), e);
        }
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        if (!(boundConfig instanceof AvroSchemaCompilerConfig config)) {
            throw new IllegalArgumentException(
                    "AvroSchemaCompiler expects an AvroSchemaCompilerConfig, got: " + boundConfig);
        }
        return new AvroWiring(config.effectivePreFlightWalk());
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        if (!(initialization instanceof AvroWiring)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        // the wiring's value-equal identity distinguishes bound walk choices; the compiling instance itself
        // is stateless — artifacts are wiring-neutral and the knob rides ParseOptions.formatLimits,
        // translated by the consuming step at configure time, never read here at record time
        return new AvroSchemaCompiler();
    }

    private record AvroWiring(boolean preFlightWalk) implements CompilerInitialization {}
}
