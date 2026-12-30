/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryUnavailableException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.SchemaNotFoundException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.SchemaResolvingException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaExceptionsTest {

    private static final ContentId ID = new ContentId(7);

    @Test
    void schemaNotFoundCarriesTheTypedId() {
        SchemaNotFoundException exception = new SchemaNotFoundException(ID);
        assertThat(exception.schemaId()).isEqualTo(ID);
        assertThat(exception.getMessage()).contains("ContentId(7)");
    }

    @Test
    void schemaResolvingCarriesTheTypedIdAndCause() {
        RuntimeException cause = new RuntimeException("cache miss");
        SchemaResolvingException cold = new SchemaResolvingException(ID);
        assertThat(cold.schemaId()).isEqualTo(ID);
        assertThat(cold.getMessage()).contains("ContentId(7)");

        SchemaResolvingException withMessage = new SchemaResolvingException(ID, "retry advised");
        assertThat(withMessage.getMessage()).isEqualTo("retry advised");

        SchemaResolvingException withCause = new SchemaResolvingException(ID, cause);
        assertThat(withCause.getCause()).isSameAs(cause);
        assertThat(withCause.schemaId()).isEqualTo(ID);
    }

    @Test
    void typedIdAccessorsRejectNullIds() {
        assertThatThrownBy(() -> new SchemaNotFoundException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new SchemaResolvingException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new SchemaResolvingException(null, "detail")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new SchemaResolvingException(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void contentFailureRejectsNullMessage() {
        assertThatThrownBy(() -> new RegistryContentException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RegistryContentException(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RegistryContentException("msg", null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void unavailableFailureRejectsNullMessage() {
        assertThatThrownBy(() -> new RegistryUnavailableException(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RegistryUnavailableException(null, new RuntimeException()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new RegistryUnavailableException("msg", null)).isInstanceOf(NullPointerException.class);
    }
}
