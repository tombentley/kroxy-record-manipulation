/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.schema.model.ContentId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroSchemaCompilerTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";

    @Test
    void rawSchemaTypeIsAvro() {
        assertThat(new AvroSchemaCompiler().rawSchemaType()).isEqualTo("AVRO");
    }

    @Test
    void treeTypeTokenIsAvroGeneric() {
        assertThat(new AvroSchemaCompiler().treeType().name()).isEqualTo("avro-generic");
    }

    @Test
    void parsesAndExposesTheSchema() {
        Object artifact = new AvroSchemaCompiler().compile(new ContentId(11), AVRO_WIDGET);
        assertThat(artifact).isInstanceOf(Schema.class);
    }

    @Test
    void rejectsUnparseableSchemaAsContentFailure() {
        assertThatThrownBy(() -> new AvroSchemaCompiler().compile(new ContentId(12), "{\"type\":\"n\\ot-a-schema\""))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(12)")
                .hasCauseInstanceOf(SchemaParseException.class);
    }

    @Test
    void rejectsBadFieldDefaultAsContentFailure() {
        // Field defaults that do not match their type surface as AvroTypeException, not SchemaParseException —
        // these escaped the compiler before and were treated as transport failures (never poison-cached)
        assertThatThrownBy(() -> new AvroSchemaCompiler().compile(new ContentId(13),
                "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"x\",\"type\":\"int\",\"default\":\"nope\"}]}"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(13)")
                .hasCauseInstanceOf(org.apache.avro.AvroRuntimeException.class);
    }

    @Test
    void rejectsUnresolvableReferenceAsContentFailure() {
        assertThatThrownBy(() -> new AvroSchemaCompiler().compile(new ContentId(14),
                "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"x\",\"type\":\"missing.Type\"}]}"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(14)")
                .hasCauseInstanceOf(org.apache.avro.AvroRuntimeException.class);
    }

    @Test
    void rejectsNullSchema() {
        assertThatThrownBy(() -> new AvroSchemaCompiler().compile(new ContentId(1), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void unconfiguredCompilerIsUsedWithoutInitialization() {
        // an enumerated compiler with no bound wiring is used as-is (ADR 0021); initialize/create are never called
        assertThat(new AvroSchemaCompiler().treeType()).isNotNull();
    }

    @Test
    void twoPhaseContractRoundTrips() {
        AvroSchemaCompiler compiler = new AvroSchemaCompiler();
        io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization wiring = compiler.initialize(new AvroSchemaCompilerConfig());
        assertThat(compiler.create(wiring)).isInstanceOf(AvroSchemaCompiler.class);
        assertThat(compiler.initialize(new AvroSchemaCompilerConfig())).isEqualTo(wiring);
        assertThatThrownBy(() -> compiler.initialize("nope"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> compiler.create(null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
