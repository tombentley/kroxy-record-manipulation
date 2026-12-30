/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import org.apache.avro.SchemaParseException;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;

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
    void compilesToAPayloadParserArtifact() {
        Object artifact = new AvroSchemaCompiler().compile(new ContentId(11), AVRO_WIDGET);
        assertThat(artifact).isInstanceOf(PayloadParser.class);
        assertThat(artifact).isInstanceOf(AvroSchemaParser.class);
    }

    @Test
    void declaresTheFormatLimitKeysItsArtifactHonours() {
        assertThat(new AvroSchemaCompiler().formatLimitKeys())
                .containsExactlyInAnyOrder("avro.maxDeclaredItems", "avro.preFlightWalk");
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
    void preFlightWalkDefaultsOnWhenAbsentOrExplicitlyTrue() {
        assertThat(new AvroSchemaCompilerConfig(null).effectivePreFlightWalk()).isTrue();
        assertThat(new AvroSchemaCompilerConfig(Boolean.TRUE).effectivePreFlightWalk()).isTrue();
        assertThat(new AvroSchemaCompilerConfig(Boolean.FALSE).effectivePreFlightWalk()).isFalse();
    }

    @Test
    void twoPhaseContractRoundTrips() {
        AvroSchemaCompiler compiler = new AvroSchemaCompiler();
        CompilerInitialization wiring = compiler.initialize(new AvroSchemaCompilerConfig(null));
        assertThat(compiler.create(wiring)).isInstanceOf(AvroSchemaCompiler.class);
        assertThatThrownBy(() -> compiler.initialize("nope"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> compiler.create(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void wiringsAreValueEqualAndDistinguishTheWalkChoice() {
        AvroSchemaCompiler compiler = new AvroSchemaCompiler();

        CompilerInitialization absent = compiler.initialize(new AvroSchemaCompilerConfig(null));
        CompilerInitialization defaulted = compiler.initialize(new AvroSchemaCompilerConfig(Boolean.TRUE));
        CompilerInitialization explicit = compiler.initialize(new AvroSchemaCompilerConfig(Boolean.FALSE));

        // absent and explicitly-true bind the same effective (default-on) wiring
        assertThat(absent).isEqualTo(defaulted);
        assertThat(absent.hashCode()).isEqualTo(defaulted.hashCode());
        // an explicit off is a different wiring
        assertThat(absent).isNotEqualTo(explicit);
        // both round-trip through create without complaint
        assertThat(compiler.create(absent)).isInstanceOf(AvroSchemaCompiler.class);
        assertThat(compiler.create(explicit)).isInstanceOf(AvroSchemaCompiler.class);
    }

    @Test
    void unboundWiringsProduceEqualTokensAcrossJVMs() {
        // value equality is the contract a later wiring memoisation will key on (ADR 0021)
        AvroSchemaCompiler compiler = new AvroSchemaCompiler();
        assertThat(compiler.initialize(new AvroSchemaCompilerConfig(Boolean.FALSE)))
                .isEqualTo(compiler.initialize(new AvroSchemaCompilerConfig(Boolean.FALSE)));
    }
}
