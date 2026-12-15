/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import org.apache.avro.SchemaParseException;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaEntryTest {

    private static final String AVRO_WIDGET = "{\"type\":\"record\",\"name\":\"Widget\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";

    @Test
    void avroParsesAndExposesTheSchema() {
        SchemaEntry entry = SchemaEntry.avro(11, AVRO_WIDGET);
        assertThat(entry.type()).isEqualTo(SchemaEntry.Type.AVRO);
        assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
        assertThat(entry.schemaId()).isEqualTo(11);
        assertThat(entry.avroSchema()).isNotNull();
        assertThat(entry.jsonSchema()).isNull();
    }

    @Test
    void avroRejectsUnparseableSchemaAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.avro(12, "{\"type\":\"n\\ot-a-schema\""))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 12")
                .hasCauseInstanceOf(SchemaParseException.class);
    }

    @Test
    void avroRejectsNullSchema() {
        assertThatThrownBy(() -> SchemaEntry.avro(1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void jsonCompilesEachSupportedDialectIri() {
        String[] dialects = {
                "http://json-schema.org/draft-04/schema#",
                "http://json-schema.org/draft-06/schema#",
                "http://json-schema.org/draft-07/schema#",
                "https://json-schema.org/draft/2019-09/schema",
                "https://json-schema.org/draft/2020-12/schema" };
        for (String dialect : dialects) {
            SchemaEntry entry = SchemaEntry.json(21,
                    "{ \"$schema\": \"" + dialect + "\", \"type\": \"object\" }");
            assertThat(entry.type()).as(dialect).isEqualTo(SchemaEntry.Type.JSON);
            assertThat(entry.jsonSchema()).as(dialect).isNotNull();
        }
    }

    @Test
    void jsonDefaultsTo2020WhenSchemaKeywordAbsent() {
        SchemaEntry entry = SchemaEntry.json(22, "{ \"type\": \"object\" }");
        assertThat(entry.type()).isEqualTo(SchemaEntry.Type.JSON);
        assertThat(entry.jsonSchema()).isNotNull();
    }

    @Test
    void jsonRejectsUnrecognisedSchemaKeywordAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.json(23,
                "{ \"$schema\": \"http://json-schema.org/draft-03/schema#\", \"type\": \"object\" }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 23")
                .hasMessageContaining("unrecognizable schema");
    }

    @Test
    void jsonRejectsUnparseableDocumentAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.json(24, "{ not json"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 24");
    }

    @Test
    void jsonRejectsTruncatedDocumentAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.json(25, "{"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 25");
    }

    @Test
    void jsonRejectsTrailingGarbageAfterTheSchemaDocument() {
        assertThatThrownBy(() -> SchemaEntry.json(26, "{ \"type\": \"object\" } garbage"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 26");
    }

    @Test
    void jsonRejectsUncompilableDocumentAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.json(27, "{ \"items\": 5 }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 27");
    }

    @Test
    void jsonRejectsEmptyDocumentAsContentFailure() {
        assertThatThrownBy(() -> SchemaEntry.json(28, ""))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 28");
    }

    @Test
    void jsonRejectsNullSchema() {
        assertThatThrownBy(() -> SchemaEntry.json(1, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void unsupportedCarriesTheRawTypeString() {
        SchemaEntry entry = SchemaEntry.unsupported(31, "PROTOBUF");
        assertThat(entry.type()).isEqualTo(SchemaEntry.Type.UNSUPPORTED);
        assertThat(entry.rawSchemaType()).isEqualTo("PROTOBUF");
        assertThat(entry.schemaId()).isEqualTo(31);
        assertThat(entry.avroSchema()).isNull();
        assertThat(entry.jsonSchema()).isNull();
    }

    @Test
    void unsupportedRejectsNullRawType() {
        assertThatThrownBy(() -> SchemaEntry.unsupported(1, null))
                .isInstanceOf(NullPointerException.class);
    }
}
