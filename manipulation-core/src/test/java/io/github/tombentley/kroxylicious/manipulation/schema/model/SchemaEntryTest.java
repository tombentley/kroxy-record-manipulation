/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaEntryTest {

    private static final ContentId ID = new ContentId(7);
    private static final TreeType AVRO_GENERIC = TreeType.AvroGeneric.INSTANCE;
    private static final TreeType JSON_JACKSON2 = TreeType.Jackson2.INSTANCE;

    @Test
    void ofRejectsNullSchemaId() {
        assertThatThrownBy(() -> SchemaEntry.of(null, "AVRO", Map.of(), Map.of()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void ofRejectsNullRawSchemaType() {
        assertThatThrownBy(() -> SchemaEntry.of(ID, null, Map.of(), Map.of()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void ofRejectsNullMaps() {
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO", null, Map.of()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO", Map.of(), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void ofRejectsNullKeysAndValues() {
        Map<TreeType, Object> nullKey = new HashMap<>();
        nullKey.put(null, "artifact");
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO", nullKey, Map.of()))
                .isInstanceOf(NullPointerException.class);

        Map<TreeType, Object> nullValue = new HashMap<>();
        nullValue.put(AVRO_GENERIC, null);
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO", nullValue, Map.of()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("avro-generic");

        Map<TreeType, RegistryContentException> nullFailure = new HashMap<>();
        nullFailure.put(AVRO_GENERIC, null);
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO", Map.of(), nullFailure))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("avro-generic");
    }

    @Test
    void ofRejectsAFlavorInBothMaps() {
        assertThatThrownBy(() -> SchemaEntry.of(ID, "AVRO",
                Map.of(AVRO_GENERIC, "artifact"),
                Map.of(AVRO_GENERIC, new RegistryContentException("boom"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("avro-generic");
    }

    @Test
    void ofCopiesTheInputMaps() {
        Map<TreeType, Object> outcomes = new HashMap<>();
        outcomes.put(AVRO_GENERIC, "artifact");
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", outcomes, Map.of());
        outcomes.clear();
        assertThat(entry.flavors()).containsExactly(AVRO_GENERIC);
    }

    @Test
    void compiledAsReturnsTheArtifactForAPopulatedFlavor() {
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(AVRO_GENERIC, "artifact"), Map.of());
        assertThat(entry.schemaId()).isEqualTo(new ContentId(7));
        assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
        assertThat(entry.compiledAs(String.class, AVRO_GENERIC)).isEqualTo("artifact");
    }

    @Test
    void compiledAsThrowsNamingTheRawTypeWhenTheFlavorHasNoOutcome() {
        SchemaEntry entry = SchemaEntry.unsupported(new ContentId(31), "PROTOBUF");
        assertThatThrownBy(() -> entry.compiledAs(Object.class, AVRO_GENERIC))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF")
                .hasMessageContaining("ContentId(31)");
    }

    @Test
    void compiledAsThrowsNamingTheFlavorWhenTheFlavorFailedAtFetchTime() {
        RegistryContentException recorded = new RegistryContentException("compile blew up");
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(), Map.of(AVRO_GENERIC, recorded));
        assertThatThrownBy(() -> entry.compiledAs(Object.class, AVRO_GENERIC))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("AVRO")
                .hasMessageContaining("avro-generic")
                .hasMessageContaining("ContentId(7)")
                .cause().isSameAs(recorded);
        // Other flavors of the same id are served normally
        SchemaEntry healthy = SchemaEntry.of(ID, "AVRO", Map.of(JSON_JACKSON2, "json-artifact"),
                Map.of(AVRO_GENERIC, recorded));
        assertThat(healthy.compiledAs(String.class, JSON_JACKSON2)).isEqualTo("json-artifact");
        // A flavor with no outcome at all (not even a recorded failure) fails closed naming the raw type
        assertThatThrownBy(() -> healthy.compiledAs(String.class, TreeType.ProtobufDynamic.INSTANCE))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("AVRO")
                .hasMessageContaining("protobuf-dynamic");
    }

    @Test
    void compiledAsRejectsWrongArtifactTypeNamingBoth() {
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(AVRO_GENERIC, "artifact"), Map.of());
        assertThatThrownBy(() -> entry.compiledAs(Integer.class, AVRO_GENERIC))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("String")
                .hasMessageContaining("Integer");
    }

    @Test
    void compiledAsRejectsNullArguments() {
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(AVRO_GENERIC, "artifact"), Map.of());
        assertThatThrownBy(() -> entry.compiledAs(null, AVRO_GENERIC))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> entry.compiledAs(String.class, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void flavorsIsTheUnionOfOutcomesAndFailures() {
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(AVRO_GENERIC, "artifact"),
                Map.of(JSON_JACKSON2, new RegistryContentException("json blew up")));
        assertThat(entry.flavors()).containsExactlyInAnyOrder(AVRO_GENERIC, JSON_JACKSON2);
        assertThat(SchemaEntry.unsupported(ID, "AVRO").flavors()).isEmpty();
    }

    @Test
    void rawSchemaTypeIsVerbatim() {
        SchemaEntry entry = SchemaEntry.unsupported(ID, "protobuf");
        assertThat(entry.rawSchemaType()).isEqualTo("protobuf");
    }

    @Test
    void toStringNamesTheIdAndRawTypeButNoArtifactContent() {
        SchemaEntry entry = SchemaEntry.of(ID, "AVRO", Map.of(AVRO_GENERIC, "secret-artifact-bytes"), Map.of());
        assertThat(entry.toString()).contains("ContentId(7)").contains("AVRO")
                .doesNotContain("secret-artifact-bytes");
    }

    @Test
    void unsupportedRejectsNullArguments() {
        assertThatThrownBy(() -> SchemaEntry.unsupported(null, "AVRO"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SchemaEntry.unsupported(ID, null))
                .isInstanceOf(NullPointerException.class);
    }
}
