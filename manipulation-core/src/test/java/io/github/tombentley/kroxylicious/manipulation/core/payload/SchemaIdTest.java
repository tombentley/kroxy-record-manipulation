/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaIdTest {

    private static final String SHA_256 = "0".repeat(64);

    @Test
    void contentIdPrintsItselfWithNamespaceAndValue() {
        assertThat(new ContentId(7)).hasToString("ContentId(7)");
        assertThat(new ContentId(-1)).hasToString("ContentId(-1)");
        assertThat(new ContentId(Integer.MIN_VALUE)).hasToString("ContentId(-2147483648)");
        assertThat(new ContentId(Integer.MAX_VALUE)).hasToString("ContentId(2147483647)");
    }

    @Test
    void globalId32PrintsItselfWithNamespaceAndValue() {
        assertThat(new GlobalId32(7)).hasToString("GlobalId32(7)");
    }

    @Test
    void fileSchemaIdPrintsRawTypeAndHash() {
        assertThat(new FileSchemaId("AVRO", SHA_256)).hasToString("FileSchemaId(AVRO," + SHA_256 + ")");
    }

    @Test
    void typedIdsCarryNoControlCharactersAndNoNull() {
        assertPrintableSingleLine(new ContentId(42).toString());
        assertPrintableSingleLine(new GlobalId32(42).toString());
        assertPrintableSingleLine(new FileSchemaId("JSON", SHA_256).toString());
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

    @Test
    void fileSchemaIdValueEqualityIsContentDerived() {
        // the path is never part of the identity — identical content at two paths is the same id
        assertThat(new FileSchemaId("AVRO", SHA_256)).isEqualTo(new FileSchemaId("AVRO", SHA_256));
        assertThat(new FileSchemaId("AVRO", SHA_256).hashCode()).isEqualTo(new FileSchemaId("AVRO", SHA_256).hashCode());
        // a different document (different hash) or a different raw type is a different identity
        assertThat(new FileSchemaId("AVRO", SHA_256)).isNotEqualTo(new FileSchemaId("AVRO", "1".repeat(64)));
        assertThat(new FileSchemaId("AVRO", SHA_256)).isNotEqualTo(new FileSchemaId("JSON", SHA_256));
        // same content, different raw type — still distinct
        assertThat(new FileSchemaId("avro", SHA_256)).isNotEqualTo(new FileSchemaId("AVRO", SHA_256));
    }

    @Test
    void fileSchemaIdRejectsABlankRawSchemaType() {
        assertThatThrownBy(() -> new FileSchemaId("", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId(" ", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("  ", SHA_256)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fileSchemaIdRejectsUnsafeRawSchemaTypeTokens() {
        assertThatThrownBy(() -> new FileSchemaId("AV RO", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AV\tRO", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AV\nRO", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("(AVRO)", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AV,RO", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("/AVRO", SHA_256)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AVRO\u0000", SHA_256)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fileSchemaIdRejectsMalformedHashes() {
        assertThatThrownBy(() -> new FileSchemaId("AVRO", "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AVRO", "0".repeat(63))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AVRO", "0".repeat(65))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileSchemaId("AVRO", "g".repeat(64))).isInstanceOf(IllegalArgumentException.class);
        // upper-case hex is not the canonical form — one identity per document, not two
        assertThatThrownBy(() -> new FileSchemaId("AVRO", "A".repeat(64))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fileSchemaIdAcceptsOpenTokensWithDotsAndDashes() {
        assertThat(new FileSchemaId("avro-file.v2", SHA_256).rawSchemaType()).isEqualTo("avro-file.v2");
        assertThat(new FileSchemaId("JSON", SHA_256).rawSchemaType()).isEqualTo("JSON");
        assertThat(new FileSchemaId("_RAW", SHA_256).rawSchemaType()).isEqualTo("_RAW");
    }

    @Test
    void fileSchemaIdRejectsNullComponents() {
        assertThatThrownBy(() -> new FileSchemaId(null, SHA_256)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new FileSchemaId("AVRO", null)).isInstanceOf(NullPointerException.class);
    }

    private static void assertPrintableSingleLine(String s) {
        assertThat(s).doesNotContain("\n").doesNotContain("\r");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            assertThat(c >= 0x20 && c != 0x7F).isTrue();
        }
    }
}
