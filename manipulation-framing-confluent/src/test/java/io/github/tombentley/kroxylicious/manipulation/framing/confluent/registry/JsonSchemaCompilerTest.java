/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import org.junit.jupiter.api.Test;

import com.networknt.schema.JsonSchema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.SacrificialServer;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonSchemaCompilerTest {

    @Test
    void rawSchemaTypeIsJson() {
        assertThat(new JsonSchemaCompiler().rawSchemaType()).isEqualTo("JSON");
    }

    @Test
    void compilesEachSupportedDialectIri() {
        String[] dialects = {
                "http://json-schema.org/draft-04/schema#",
                "http://json-schema.org/draft-06/schema#",
                "http://json-schema.org/draft-07/schema#",
                "https://json-schema.org/draft/2019-09/schema",
                "https://json-schema.org/draft/2020-12/schema" };
        for (String dialect : dialects) {
            Object artifact = new JsonSchemaCompiler().compile(21,
                    "{ \"$schema\": \"" + dialect + "\", \"type\": \"object\" }");
            assertThat(artifact).as(dialect).isInstanceOf(JsonSchema.class);
        }
    }

    @Test
    void defaultsTo2020WhenSchemaKeywordAbsent() {
        Object artifact = new JsonSchemaCompiler().compile(22, "{ \"type\": \"object\" }");
        assertThat(artifact).isInstanceOf(JsonSchema.class);
    }

    @Test
    void rejectsUnrecognisedSchemaKeywordAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(23,
                "{ \"$schema\": \"http://json-schema.org/draft-03/schema#\", \"type\": \"object\" }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 23")
                .hasMessageContaining("unrecognizable schema");
    }

    @Test
    void rejectsUnparseableDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(24, "{ not json"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 24");
    }

    @Test
    void rejectsTruncatedDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(25, "{"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 25");
    }

    @Test
    void rejectsTrailingGarbageAfterTheSchemaDocument() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(26, "{ \"type\": \"object\" } garbage"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 26");
    }

    @Test
    void rejectsUncompilableDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(27, "{ \"items\": 5 }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 27");
    }

    @Test
    void rejectsEmptyDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(28, ""))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("schema id 28");
    }

    @Test
    void remoteRefIsNotFetchedAtCompileTime() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            Object artifact = new JsonSchemaCompiler().compile(29,
                    "{ \"type\": \"object\", \"properties\": { "
                            + "\"a\": { \"$ref\": \"" + remote.baseUrl() + "/remote.json\" } } }");
            assertThat(artifact).isInstanceOf(JsonSchema.class);
            assertThat(remote.hitCount()).isZero();
        }
    }

    @Test
    void rejectsNullSchema() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(1, null))
                .isInstanceOf(NullPointerException.class);
    }
}
