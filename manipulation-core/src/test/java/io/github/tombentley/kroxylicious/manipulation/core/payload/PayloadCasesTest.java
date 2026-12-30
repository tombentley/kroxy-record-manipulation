/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shape tests for the {@link Payload} union: the sealed hierarchy's permitted types.
 */
class PayloadCasesTest {

    @Test
    void payloadIsSealedOverExactlyTheFiveCases() {
        assertThat(Payload.class.isSealed()).isTrue();
        assertThat(Payload.class.getPermittedSubclasses())
                .containsExactlyInAnyOrder(
                        Payload.Null.class,
                        Payload.Empty.class,
                        Payload.Bytes.class,
                        Payload.SchemaTagged.class,
                        Payload.Tree.class);
    }

    @Test
    void allCasesAreFinal() {
        for (Class<?> permitted : Payload.class.getPermittedSubclasses()) {
            assertThat(Payload.class.isAssignableFrom(permitted)).isTrue();
            assertThat(java.lang.reflect.Modifier.isFinal(permitted.getModifiers()))
                    .as("%s is final", permitted.getSimpleName())
                    .isTrue();
        }
    }

    @Test
    void casesAreExhaustivelyHandledWithoutADefaultArm() {
        // Compilation of this method is the test: if a case is added, the switch stops being exhaustive
        // and this file no longer compiles.
        Payload payload = Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1 }));
        String branch = switch (payload) {
            case Payload.Null n -> "absent";
            case Payload.Empty e -> "empty";
            case Payload.Bytes b -> "bytes";
            case Payload.SchemaTagged s -> "schema-tagged";
            case Payload.Tree t -> "tree";
        };
        assertThat(branch).isEqualTo("bytes");
    }
}
