/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaResolvingExceptionTest {

    @Test
    void carriesTheIdAndTheTemporaryCase() {
        SchemaResolvingException e = new SchemaResolvingException(123);
        assertThat(e).isInstanceOf(TemporaryTransformException.class);
        assertThat(e.schemaId()).isEqualTo(123);
        assertThat(e.getMessage()).contains("123");
    }

    @Test
    void acceptsADetailMessage() {
        SchemaResolvingException e = new SchemaResolvingException(9, "cold cache");
        assertThat(e.schemaId()).isEqualTo(9);
        assertThat(e.getMessage()).isEqualTo("cold cache");
    }

    @Test
    void carriesTheIdWithACause() {
        RuntimeException cause = new RuntimeException("boom");
        SchemaResolvingException e = new SchemaResolvingException(77, cause);
        assertThat(e.schemaId()).isEqualTo(77);
        assertThat(e).hasCause(cause);
    }

    @Test
    void detailMessageMustNotBeNull() {
        assertThatThrownBy(() -> new SchemaResolvingException(1, (String) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new SchemaResolvingException(1, (Throwable) null))
                .isInstanceOf(NullPointerException.class);
    }
}
