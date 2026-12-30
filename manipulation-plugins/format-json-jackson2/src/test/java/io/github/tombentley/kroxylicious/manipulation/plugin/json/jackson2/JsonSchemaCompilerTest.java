/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonSchemaCompilerTest {

    @Test
    void rawSchemaTypeIsJson() {
        assertThat(new JsonSchemaCompiler().rawSchemaType()).isEqualTo("JSON");
    }

    @Test
    void treeTypeTokenIsJackson2() {
        assertThat(new JsonSchemaCompiler().treeType().name()).isEqualTo("jackson2");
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
            Object artifact = new JsonSchemaCompiler().compile(new ContentId(21),
                    "{ \"$schema\": \"" + dialect + "\", \"type\": \"object\" }");
            assertThat(artifact).as(dialect).isInstanceOf(PayloadParser.class);
        }
    }

    @Test
    void defaultsTo2020WhenSchemaKeywordAbsent() {
        Object artifact = new JsonSchemaCompiler().compile(new ContentId(22), "{ \"type\": \"object\" }");
        assertThat(artifact).isInstanceOf(PayloadParser.class);
    }

    @Test
    void rejectsUnrecognisedSchemaKeywordAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(23),
                "{ \"$schema\": \"http://json-schema.org/draft-03/schema#\", \"type\": \"object\" }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(23)")
                .hasMessageContaining("not a compilable JSON Schema document");
    }

    @Test
    void rejectsUnparseableDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(24), "{ not json"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(24)");
    }

    @Test
    void rejectsTruncatedDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(25), "{"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(25)");
    }

    @Test
    void rejectsTrailingGarbageAfterTheSchemaDocument() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(26), "{ \"type\": \"object\" } garbage"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(26)");
    }

    @Test
    void rejectsUncompilableDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(27), "{ \"items\": 5 }"))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(27)");
    }

    @Test
    void rejectsEmptyDocumentAsContentFailure() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(28), ""))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(28)");
    }

    @Test
    void remoteRefIsNotFetchedAtCompileTime() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            Object artifact = new JsonSchemaCompiler().compile(new ContentId(29),
                    "{ \"type\": \"object\", \"properties\": { "
                            + "\"a\": { \"$ref\": \"" + remote.baseUrl() + "/remote.json\" } } }");
            assertThat(artifact).isInstanceOf(PayloadParser.class);
            assertThat(remote.hitCount()).isZero();
        }
    }

    @Test
    void rejectsNullSchema() {
        assertThatThrownBy(() -> new JsonSchemaCompiler().compile(new ContentId(1), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void twoPhaseContractRoundTrips() {
        JsonSchemaCompiler compiler = new JsonSchemaCompiler();
        CompilerInitialization wiring = compiler.initialize(new JsonSchemaCompilerConfig());
        assertThat(compiler.create(wiring)).isInstanceOf(JsonSchemaCompiler.class);
        assertThat(compiler.initialize(new JsonSchemaCompilerConfig())).isEqualTo(wiring);
        assertThatThrownBy(() -> compiler.initialize("nope"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> compiler.create(null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
