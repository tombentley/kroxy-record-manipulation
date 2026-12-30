/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TreeTypeTest {

    @Test
    void builtInTokensAreStableAndLowercase() {
        assertThat(TreeType.Jackson2.INSTANCE.name()).isEqualTo("jackson2");
        assertThat(TreeType.Jackson3.INSTANCE.name()).isEqualTo("jackson3");
        assertThat(TreeType.AvroGeneric.INSTANCE.name()).isEqualTo("avro-generic");
        assertThat(new TreeType.AvroSpecific(String.class).name()).isEqualTo("avro-specific");
        assertThat(TreeType.ProtobufDynamic.INSTANCE.name()).isEqualTo("protobuf-dynamic");
        assertThat(new TreeType.ProtobufCompiled(String.class).name()).isEqualTo("protobuf-compiled");
    }

    @Test
    void builtInTokensNeverReferenceTreeClasses() {
        assertThat(new TreeType.AvroSpecific(SchemaCompilersTest.class).name()).doesNotContain("SchemaCompilersTest");
        assertThat(new TreeType.ProtobufCompiled(SchemaCompilersTest.class).name())
                .doesNotContain("SchemaCompilersTest");
    }

    @Test
    void scalarBuiltInsAreSingletons() {
        assertThat(TreeType.Jackson2.INSTANCE).isSameAs(TreeType.Jackson2.INSTANCE);
        assertThat(TreeType.Jackson3.INSTANCE).isSameAs(TreeType.Jackson3.INSTANCE);
        assertThat(TreeType.AvroGeneric.INSTANCE).isSameAs(TreeType.AvroGeneric.INSTANCE);
        assertThat(TreeType.ProtobufDynamic.INSTANCE).isSameAs(TreeType.ProtobufDynamic.INSTANCE);
    }

    @Test
    void parametricBuiltInsAreValueObjectsEqualByClass() {
        assertThat(new TreeType.AvroSpecific(String.class)).isEqualTo(new TreeType.AvroSpecific(String.class));
        assertThat(new TreeType.AvroSpecific(String.class)).isNotEqualTo(new TreeType.AvroSpecific(Integer.class));
        assertThat(new TreeType.AvroSpecific(String.class).hashCode())
                .isEqualTo(new TreeType.AvroSpecific(String.class).hashCode());
        assertThat(new TreeType.ProtobufCompiled(String.class)).isEqualTo(new TreeType.ProtobufCompiled(String.class));
        assertThat(new TreeType.ProtobufCompiled(String.class))
                .isNotEqualTo(new TreeType.ProtobufCompiled(Integer.class));
    }

    @Test
    void parametricBuiltInsRejectNullClasses() {
        assertThatThrownBy(() -> new TreeType.AvroSpecific(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TreeType.ProtobufCompiled(null)).isInstanceOf(NullPointerException.class);
    }
}
