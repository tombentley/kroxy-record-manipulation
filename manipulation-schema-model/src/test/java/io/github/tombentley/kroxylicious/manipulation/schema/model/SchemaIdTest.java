/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaIdTest {

    @Test
    void contentIdDescribesItselfWithNamespaceAndValue() {
        assertThat(new ContentId(7).describe()).isEqualTo("ContentId(7)");
        assertThat(new ContentId(-1).describe()).isEqualTo("ContentId(-1)");
    }

    @Test
    void globalId32DescribesItselfWithNamespaceAndValue() {
        assertThat(new GlobalId32(7).describe()).isEqualTo("GlobalId32(7)");
    }

    @Test
    void valueEqualityAndNamespace() {
        assertThat(new ContentId(7)).isEqualTo(new ContentId(7));
        assertThat(new ContentId(7).hashCode()).isEqualTo(new ContentId(7).hashCode());
        assertThat(new GlobalId32(7)).isEqualTo(new GlobalId32(7));
        // Same wire value, different namespace — different schemas
        assertThat(new ContentId(7)).isNotEqualTo(new GlobalId32(7));
        assertThat(new ContentId(7)).isNotEqualTo(new ContentId(8));
    }
}
