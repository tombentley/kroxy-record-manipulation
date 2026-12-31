/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroDomainValidationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;

/**
 * Configuration-binding behaviour: every rejection the plan demands, reported at startup with the offending
 * entry and sub-check named — never at record time, never with a value.
 */
class AvroDomainValidationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode text(String token) {
        return MAPPER.getNodeFactory().textNode(token);
    }

    private static JsonNode tokenList(String... tokens) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String token : tokens) {
            array.add(token);
        }
        return array;
    }

    private static AvroDomainValidationConfig.SubCheck check(String kind, String cel, String message) {
        return new AvroDomainValidationConfig.SubCheck(text(kind), cel, message);
    }

    private static AvroDomainValidationConfig.SubCheck check(List<String> kinds, String cel, String message) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String kind : kinds) {
            array.add(kind);
        }
        return new AvroDomainValidationConfig.SubCheck(array, cel, message);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, Long minMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, null, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, String code, Long minMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, code, minMatches, null, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, Long minMatches, Long maxMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, maxMatches, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, String code, Long minMatches, Long maxMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return new AvroDomainValidationConfig.Validation(path, code, minMatches, maxMatches, List.of(checks));
    }

    private static io.kroxylicious.proxy.plugin.PluginConfigurationException failure(
                                                                                     List<AvroDomainValidationConfig.Validation> validations) {
        return Assertions.catchThrowableOfType(PluginConfigurationException.class,
                () -> new AvroDomainValidation().configure(
                        new AvroDomainValidationConfig(null, validations), bareContext()));
    }

    private static io.kroxylicious.proxy.plugin.PluginConfigurationException failure(AvroDomainValidationConfig config) {
        return Assertions.catchThrowableOfType(PluginConfigurationException.class,
                () -> new AvroDomainValidation().configure(config, bareContext()));
    }

    private static PayloadInitializationContext bareContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service named '" + instanceName + "' in this test");
            }
        };
    }

    /** Configuration binding succeeded — no service lookup, no registry: the transform is built with no I/O. */
    private static io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform configured(AvroDomainValidationConfig config) {
        return new AvroDomainValidation().configure(config, bareContext());
    }

    @Test
    void validationsMustBeConfigured() {
        Assertions.assertThat(failure((List<AvroDomainValidationConfig.Validation>) null))
                .hasMessageContaining("validations must be configured");
        Assertions.assertThat(failure(List.of()))
                .hasMessageContaining("validations must not be empty");
    }

    @Test
    void validationsMustNotContainNullEntries() {
        var withNull = new java.util.ArrayList<AvroDomainValidationConfig.Validation>();
        withNull.add(null);
        Assertions.assertThat(failure(withNull))
                .hasMessageContaining("validations[0] must not be null");
    }

    @Test
    void nullEntriesInTheChecksListAreRejectedAtBinding() {
        var checks = new java.util.ArrayList<AvroDomainValidationConfig.SubCheck>();
        checks.add(null);
        Assertions.assertThatThrownBy(
                () -> new AvroDomainValidationConfig.Validation("$.x", null, 1L, null, checks))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("checks[0] must not be null");
    }

    @Test
    void treeTypeIsCheckedAtBinding() {
        Assertions.assertThatThrownBy(() -> new AvroDomainValidationConfig("  ",
                List.of(entry("$.x", 1L, check("string", "true", "m")))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType must not be blank");
    }

    @Test
    void pathsMustBeNonBlankAndCompile() {
        Assertions.assertThat(failure(List.of(entry(null, 1L, check("string", "true", "m")))))
                .hasMessageContaining(".path must not be blank");
        Assertions.assertThat(failure(List.of(entry("  ", 1L, check("string", "true", "m")))))
                .hasMessageContaining(".path must not be blank");
        Assertions.assertThat(failure(List.of(entry("$[", 1L, check("string", "true", "m")))))
                .hasMessageContaining("does not compile");
    }

    @Test
    void minMatchesIsRequiredWithNoDefault() {
        Assertions.assertThat(failure(List.of(entry("$.x", null, check("string", "true", "m")))))
                .hasMessageContaining(".minMatches is required");
    }

    @Test
    void multiplicityBoundsAreRejectedWhenInvertedOrNegative() {
        Assertions.assertThat(failure(List.of(entry("$.x", 2L, 1L, check("string", "true", "m")))))
                .hasMessageContaining("maxMatches").hasMessageContaining("minMatches");
        Assertions.assertThat(failure(List.of(entry("$.x", -1L, check("string", "true", "m")))))
                .hasMessageContaining("minMatches must not be negative");
        Assertions.assertThat(failure(List.of(entry("$.x", 0L, -1L, check("string", "true", "m")))))
                .hasMessageContaining("maxMatches").hasMessageContaining("minMatches");
    }

    @Test
    void checksMustBePresentAndNonBlank() {
        Assertions.assertThat(failure(List.of(entry("$.x", 1L))))
                .hasMessageContaining(".checks must not be empty");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("string", null, "m")))))
                .hasMessageContaining(".check must not be blank");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("string", "  ", "m")))))
                .hasMessageContaining(".check must not be blank");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("string", "true", null)))))
                .hasMessageContaining(".message must not be blank");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("string", "true", "  ")))))
                .hasMessageContaining(".message must not be blank");
    }

    @Test
    void kindsAreRequiredClosedSetTokensOrLists() {
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidationConfig.SubCheck(null, "true", "m")))))
                .hasMessageContaining(".kind is required");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidationConfig.SubCheck(tokenList(), "true", "m")))))
                .hasMessageContaining("must not be an empty list");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidationConfig.SubCheck(MAPPER.getNodeFactory().booleanNode(true), "true", "m")))))
                .hasMessageContaining("must be a token or a list of tokens");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidationConfig.SubCheck(
                        MAPPER.getNodeFactory().arrayNode().add(MAPPER.getNodeFactory().numberNode(3)), "true", "m")))))
                .hasMessageContaining(".kind[0] must be a token");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("bogus", "true", "m")))))
                .hasMessageContaining("bool, int, uint, double, string, bytes, timestamp, null, map, list, any");
    }

    @Test
    void kindTokensAreCaseInsensitiveAndDeduplicate() {
        // "STRING" and "sTRING" both parse; duplicates collapse
        Assertions.assertThat(configured(new AvroDomainValidationConfig(null,
                List.of(entry("$.x", 1L, check(List.of("STRING", "string"), "true", "m")))))).isNotNull();
    }

    @Test
    void overlappingSubCheckKindsWithinOneEntryAreRejected() {
        // string ⊂ [string, int] — the overlap admits the same signature twice
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                check("string", "true", "m1"),
                check(List.of("string", "int"), "true", "m2")))))
                .hasMessageContaining("pairwise disjoint");
        // int ⊂ [string, int] overlapping from the other side
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                check(List.of("int", "double"), "true", "m1"),
                check("int", "true", "m2")))))
                .hasMessageContaining("pairwise disjoint");
    }

    @Test
    void subChecksWithDisjointKindsBindFine() {
        Assertions.assertThat(configured(new AvroDomainValidationConfig(null,
                List.of(entry("$.x", 1L,
                        check("string", "true", "m1"),
                        check("int", "true", "m2"),
                        check("null", "true", "m3"))))))
                .isNotNull();
    }

    @Test
    void oversizedExpressionExceedsTheSourceCap() {
        String oversize = "value.size() > 0 && " + "x > 0 || ".repeat(1200) + "x > 0";
        // 1200 * 9 + ~20 = well past the 4096-byte cap
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("string", oversize, "m")))))
                .hasMessageContaining("source cap");
    }

    @Test
    void codeIsDefaultedAndBounded() {
        io.kroxylicious.proxy.plugin.PluginConfigurationException tooLong = failure(List.of(
                entry("$.x", "c".repeat(65), 1L, check("string", "true", "m"))));
        Assertions.assertThat(tooLong).hasMessageContaining("code exceeds");
        io.kroxylicious.proxy.plugin.PluginConfigurationException blank = failure(List.of(
                entry("$.x", "   ", 1L, check("string", "true", "m"))));
        Assertions.assertThat(blank).hasMessageContaining("code must not be blank");
    }

    @Test
    void entriesAtTheWarningThresholdStillBind() {
        List<AvroDomainValidationConfig.Validation> many = new java.util.ArrayList<>();
        for (int i = 0; i < 101; i++) {
            many.add(entry("$.x" + i, 0L, check("string", "true", "m")));
        }
        // 100+ entries warn, they do not fail
        Assertions.assertThat(configured(new AvroDomainValidationConfig(null, many))).isNotNull();
    }
}
