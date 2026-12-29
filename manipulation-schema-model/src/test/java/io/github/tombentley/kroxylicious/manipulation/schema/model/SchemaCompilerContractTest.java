/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.lang.reflect.Method;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaCompilerContractTest {

    @Test
    void compileDeclaresNoRegistryFailureType() throws NoSuchMethodException {
        // The failure contract is unrestricted: anything compile throws, of any type, is wrapped by the
        // caller. A throws clause here would be a lie the type system enforces.
        Method compile = SchemaCompiler.class.getMethod("compile", SchemaId.class, String.class);
        assertThat(compile.getExceptionTypes()).isEmpty();
    }

    @Test
    void formatLimitKeysDefaultsToTheEmptySet() {
        SchemaCompiler bare = new SchemaCompiler() {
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
                return new Object();
            }

            @Override
            public CompilerInitialization initialize(Object boundConfig) {
                return new BareInitialization();
            }

            @Override
            public SchemaCompiler create(CompilerInitialization initialization) {
                return this;
            }
        };
        assertThat(bare.formatLimitKeys()).isEmpty();
    }

    @Test
    void wiringRoundTripProducesValueEqualTokens() {
        FixtureCompiler compiler = new FixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        CompilerInitialization first = compiler.initialize("preFlightWalk=false");
        CompilerInitialization second = compiler.initialize("preFlightWalk=false");
        assertThat(first).isEqualTo(second);
        assertThat(first.hashCode()).isEqualTo(second.hashCode());
        // create() consumes the token; the enumerated instance is never used for work once wired
        SchemaCompiler wired = compiler.create(first);
        assertThat(wired).isNotSameAs(compiler);
        assertThat(wired.rawSchemaType()).contains("wired");
    }

    @Test
    void createRejectsAForeignToken() {
        FixtureCompiler compiler = new FixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        assertThatThrownBy(() -> compiler.create(new BareInitialization()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private record BareInitialization() implements CompilerInitialization {}
}
