/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.net.URL;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaCompilersTest {

    private static final TreeType AVRO_GENERIC = TreeType.AvroGeneric.INSTANCE;
    private static final TreeType JSON_JACKSON2 = TreeType.Jackson2.INSTANCE;

    @Test
    void twoCompilersForOneRawTypeWithDifferentTreeTypesBothLoad() {
        SchemaCompilers compilers = SchemaCompilers.of(List.of(
                new FixtureCompiler("AVRO", AVRO_GENERIC),
                new FixtureCompilerB("AVRO", new TreeType.AvroSpecific(SchemaCompilersTest.class))));
        assertThat(compilers.forRawType("AVRO")).hasSize(2);
        // Sorted by token: avro-generic < avro-specific
        assertThat(compilers.forRawType("avro"))
                .extracting(c -> c.treeType().name())
                .containsExactly("avro-generic", "avro-specific");
    }

    @Test
    void forRawTypeIsCaseInsensitiveAndEmptyWhenNoneLoaded() {
        SchemaCompilers compilers = SchemaCompilers.of(List.of(new FixtureCompiler("AVRO", AVRO_GENERIC)));
        assertThat(compilers.forRawType("avro")).hasSize(1);
        assertThat(compilers.forRawType("Avro")).hasSize(1);
        assertThat(compilers.forRawType("JSON")).isEmpty();
    }

    @Test
    void duplicateCapabilityNamingBothClassesAndCodeSourcesFails() {
        FixtureCompiler first = new FixtureCompiler("AVRO", AVRO_GENERIC);
        FixtureCompilerB second = new FixtureCompilerB("avro", AVRO_GENERIC);
        assertThatThrownBy(() -> SchemaCompilers.of(List.of(first, second)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("duplicate schema compiler capability")
                .hasMessageContaining(FixtureCompiler.class.getName())
                .hasMessageContaining(FixtureCompilerB.class.getName())
                .hasMessageContaining("avro-generic")
                .hasMessageContaining(codeSourceOf(FixtureCompiler.class))
                .hasMessageContaining(codeSourceOf(FixtureCompilerB.class));
    }

    @Test
    void sharedTokenFromDifferentClassesFailsEvenWithDifferentRawTypes() {
        FixtureCompiler first = new FixtureCompiler("AVRO", AVRO_GENERIC);
        FixtureCompilerB second = new FixtureCompilerB("JSON", AVRO_GENERIC);
        assertThatThrownBy(() -> SchemaCompilers.of(List.of(first, second)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("duplicate schema compiler tree type")
                .hasMessageContaining("avro-generic")
                .hasMessageContaining(FixtureCompiler.class.getName())
                .hasMessageContaining(FixtureCompilerB.class.getName())
                .hasMessageContaining(codeSourceOf(FixtureCompiler.class))
                .hasMessageContaining(codeSourceOf(FixtureCompilerB.class));
    }

    @Test
    void sameTokenFromTheSameClassIsOneCompiler() {
        SchemaCompilers compilers = SchemaCompilers.of(List.of(
                new FixtureCompiler("AVRO", AVRO_GENERIC),
                new FixtureCompiler("AVRO", AVRO_GENERIC)));
        assertThat(compilers.forRawType("AVRO")).hasSize(1);
    }

    @Test
    void differentEcosystemsCoexistForTheSameRawType() {
        // Jackson 2 and Jackson 3 both compile JSON; different tokens, no failure
        SchemaCompilers compilers = SchemaCompilers.of(List.of(
                new FixtureCompiler("JSON", TreeType.Jackson2.INSTANCE),
                new FixtureCompilerB("JSON", TreeType.Jackson3.INSTANCE)));
        assertThat(compilers.forRawType("JSON")).hasSize(2);
    }

    @Test
    void allIsDeterministicRegardlessOfSuppliedOrder() {
        List<SchemaCompiler> forward = SchemaCompilers.of(List.of(
                new FixtureCompiler("AVRO", AVRO_GENERIC),
                new FixtureCompilerB("JSON", JSON_JACKSON2))).all();
        List<SchemaCompiler> reversed = SchemaCompilers.of(List.of(
                new FixtureCompilerB("JSON", JSON_JACKSON2),
                new FixtureCompiler("AVRO", AVRO_GENERIC))).all();
        assertThat(forward).extracting(c -> c.getClass().getName() + ":" + c.rawSchemaType())
                .containsExactlyElementsOf(reversed.stream().map(c -> c.getClass().getName() + ":" + c.rawSchemaType()).toList());
        assertThat(forward).extracting(SchemaCompiler::rawSchemaType).containsExactly("AVRO", "JSON");
    }

    @Test
    void describeNamesClassAndCodeSource() {
        String describe = SchemaCompilers.describe(new FixtureCompiler("AVRO", AVRO_GENERIC));
        assertThat(describe).contains(FixtureCompiler.class.getName()).contains("code source");
        assertThatThrownBy(() -> SchemaCompilers.describe(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullElementsAreRejected() {
        assertThatThrownBy(() -> SchemaCompilers.of(List.of(new FixtureCompiler("AVRO", AVRO_GENERIC), null)))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SchemaCompilers.of(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aCompilerViolatingTheContractIsRejectedNamingItsClass() {
        SchemaCompiler blankRawType = new FixtureCompiler("AVRO", AVRO_GENERIC) {
            @Override
            public String rawSchemaType() {
                return "  ";
            }
        };
        assertThatThrownBy(() -> SchemaCompilers.of(List.of(blankRawType)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(blankRawType.getClass().getName());

        SchemaCompiler nullTreeType = new FixtureCompiler("AVRO", AVRO_GENERIC) {
            @Override
            public TreeType treeType() {
                return null;
            }
        };
        assertThatThrownBy(() -> SchemaCompilers.of(List.of(nullTreeType)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(nullTreeType.getClass().getName());
    }

    @Test
    void returnedCollectionsAreUnmodifiable() {
        SchemaCompilers compilers = SchemaCompilers.of(List.of(new FixtureCompiler("AVRO", AVRO_GENERIC)));
        assertThatThrownBy(() -> compilers.all().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> compilers.forRawType("AVRO").clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    private static String codeSourceOf(Class<?> type) {
        try {
            java.security.CodeSource source = type.getProtectionDomain().getCodeSource();
            URL location = source == null ? null : source.getLocation();
            if (location == null) {
                throw new IllegalStateException("no code source for " + type);
            }
            return location.toString();
        }
        catch (SecurityException e) {
            throw new IllegalStateException("no code source for " + type, e);
        }
    }
}
