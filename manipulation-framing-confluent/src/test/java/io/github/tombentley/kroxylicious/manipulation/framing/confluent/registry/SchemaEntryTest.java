/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import com.networknt.schema.JsonSchema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaEntryTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";
    private static final String JSON_OBJECT = "{ \"type\": \"object\" }";

    @Test
    void schemaIdAndRawSchemaTypeRoundTrip() {
        SchemaEntry entry = SchemaEntry.compiled(11, "AVRO", new AvroSchemaCompiler().compile(11, AVRO_WIDGET));
        assertThat(entry.schemaId()).isEqualTo(11);
        assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
        assertThat(entry.isCompiled()).isTrue();
    }

    @Test
    void rawSchemaTypeIsKeptVerbatim() {
        SchemaEntry entry = SchemaEntry.unsupported(31, "protobuf");
        assertThat(entry.rawSchemaType()).isEqualTo("protobuf");
    }

    @Test
    void compiledRejectsNullArtifact() {
        assertThatThrownBy(() -> SchemaEntry.compiled(1, "AVRO", null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void compiledRejectsNullRawType() {
        assertThatThrownBy(() -> SchemaEntry.compiled(1, null, new Object()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void compiledAsReturnsTheArtifactForTheRightType() {
        SchemaEntry entry = SchemaEntry.compiled(12, "AVRO", new AvroSchemaCompiler().compile(12, AVRO_WIDGET));
        assertThat(entry.compiledAs(Schema.class)).isNotNull();
    }

    @Test
    void compiledAsRejectsWrongArtifactTypeAsContentFailure() {
        SchemaEntry entry = SchemaEntry.compiled(13, "JSON", new JsonSchemaCompiler().compile(13, JSON_OBJECT));
        assertThatThrownBy(() -> entry.compiledAs(Schema.class))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 13");
    }

    @Test
    void compiledAsRejectsNullType() {
        SchemaEntry entry = SchemaEntry.compiled(14, "JSON", new JsonSchemaCompiler().compile(14, JSON_OBJECT));
        assertThatThrownBy(() -> entry.compiledAs(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void unsupportedEntryCarriesNoArtifactAndFailsNamingTheRawType() {
        SchemaEntry entry = SchemaEntry.unsupported(15, "PROTOBUF");
        assertThat(entry.isCompiled()).isFalse();
        assertThat(entry.schemaId()).isEqualTo(15);
        assertThat(entry.rawSchemaType()).isEqualTo("PROTOBUF");
        assertThatThrownBy(() -> entry.compiledAs(Schema.class))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF");
    }

    @Test
    void unsupportedRejectsNullRawType() {
        assertThatThrownBy(() -> SchemaEntry.unsupported(1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void builtInCompilersFeedTheContainer() {
        SchemaEntry avro = SchemaEntry.compiled(16, "AVRO", new AvroSchemaCompiler().compile(16, AVRO_WIDGET));
        assertThat(avro.compiledAs(Schema.class)).isNotNull();
        SchemaEntry json = SchemaEntry.compiled(17, "JSON", new JsonSchemaCompiler().compile(17, JSON_OBJECT));
        assertThat(json.compiledAs(JsonSchema.class)).isNotNull();
    }
}
