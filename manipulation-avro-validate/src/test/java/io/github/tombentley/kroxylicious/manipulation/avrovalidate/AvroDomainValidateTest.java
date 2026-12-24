/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.avrovalidate;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;

/**
 * Configuration-binding behaviour: every rejection the plan demands, reported at startup with the offending
 * entry and sub-check named — never at record time, never with a value.
 */
class AvroDomainValidateTest {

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

    private static AvroDomainValidate.SubCheck check(String kind, String cel, String message) {
        return new AvroDomainValidate.SubCheck(text(kind), cel, message);
    }

    private static AvroDomainValidate.SubCheck check(List<String> kinds, String cel, String message) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String kind : kinds) {
            array.add(kind);
        }
        return new AvroDomainValidate.SubCheck(array, cel, message);
    }

    private static AvroDomainValidate.Validation entry(String path, Long minMatches,
                                                       AvroDomainValidate.SubCheck... checks) {
        return entry(path, null, minMatches, null, checks);
    }

    private static AvroDomainValidate.Validation entry(String path, String code, Long minMatches,
                                                       AvroDomainValidate.SubCheck... checks) {
        return entry(path, code, minMatches, null, checks);
    }

    private static AvroDomainValidate.Validation entry(String path, Long minMatches, Long maxMatches,
                                                       AvroDomainValidate.SubCheck... checks) {
        return entry(path, null, minMatches, maxMatches, checks);
    }

    private static AvroDomainValidate.Validation entry(String path, String code, Long minMatches, Long maxMatches,
                                                       AvroDomainValidate.SubCheck... checks) {
        return new AvroDomainValidate.Validation(path, code, minMatches, maxMatches, List.of(checks));
    }

    private static io.kroxylicious.proxy.plugin.PluginConfigurationException failure(
                                                                                     List<AvroDomainValidate.Validation> validations) {
        return Assertions.catchThrowableOfType(PluginConfigurationException.class,
                () -> new AvroDomainValidate().configure(
                        new AvroDomainValidate.Config("registry", null, null, validations), bareContext()));
    }

    private static io.kroxylicious.proxy.plugin.PluginConfigurationException failure(AvroDomainValidate.Config config) {
        return Assertions.catchThrowableOfType(PluginConfigurationException.class,
                () -> new AvroDomainValidate().configure(config, bareContext()));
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

    /** Configuration binding succeeded — failure came later, at the service lookup (expected to throw). */
    private static Throwable bindsFine(AvroDomainValidate.Config config) {
        return org.assertj.core.api.Assertions.catchThrowable(
                () -> new AvroDomainValidate().configure(config, bareContext()));
    }

    @Test
    void validationsMustBeConfigured() {
        Assertions.assertThat(failure((List<AvroDomainValidate.Validation>) null))
                .hasMessageContaining("validations must be configured");
        Assertions.assertThat(failure(List.of()))
                .hasMessageContaining("validations must not be empty");
    }

    @Test
    void validationsMustNotContainNullEntries() {
        var withNull = new java.util.ArrayList<AvroDomainValidate.Validation>();
        withNull.add(null);
        Assertions.assertThat(failure(withNull))
                .hasMessageContaining("validations[0] must not be null");
    }

    @Test
    void nullEntriesInTheChecksListAreRejectedAtBinding() {
        var checks = new java.util.ArrayList<AvroDomainValidate.SubCheck>();
        checks.add(null);
        Assertions.assertThatThrownBy(
                () -> new AvroDomainValidate.Validation("$.x", null, 1L, null, checks))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("checks[0] must not be null");
    }

    @Test
    void serviceIsRequired() {
        Assertions.assertThat(failure(new AvroDomainValidate.Config(null, null, null,
                List.of(entry("$.x", 1L, check("string", "true", "m"))))))
                .hasMessageContaining("service must be configured");
        Assertions.assertThat(failure(new AvroDomainValidate.Config("  ", null, null,
                List.of(entry("$.x", 1L, check("string", "true", "m"))))))
                .hasMessageContaining("service must be configured");
    }

    @Test
    void treeTypeAndAvroMaxDecodedItemsAreCheckedAtBinding() {
        Assertions.assertThatThrownBy(() -> new AvroDomainValidate.Config("registry", "  ", null,
                List.of(entry("$.x", 1L, check("string", "true", "m")))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType must not be blank");
        Assertions.assertThatThrownBy(() -> new AvroDomainValidate.Config("registry", null, -1,
                List.of(entry("$.x", 1L, check("string", "true", "m")))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("avroMaxDecodedItems must be at least 0");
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
                new AvroDomainValidate.SubCheck(null, "true", "m")))))
                .hasMessageContaining(".kind is required");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidate.SubCheck(tokenList(), "true", "m")))))
                .hasMessageContaining("must not be an empty list");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidate.SubCheck(MAPPER.getNodeFactory().booleanNode(true), "true", "m")))))
                .hasMessageContaining("must be a token or a list of tokens");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L,
                new AvroDomainValidate.SubCheck(
                        MAPPER.getNodeFactory().arrayNode().add(MAPPER.getNodeFactory().numberNode(3)), "true", "m")))))
                .hasMessageContaining(".kind[0] must be a token");
        Assertions.assertThat(failure(List.of(entry("$.x", 1L, check("bogus", "true", "m")))))
                .hasMessageContaining("bool, int, uint, double, string, bytes, timestamp, null, map, list, any");
    }

    @Test
    void kindTokensAreCaseInsensitiveAndDeduplicate() {
        // "STRING" and "sTRING" both parse; duplicates collapse — binding reaches the service lookup
        Throwable error = bindsFine(new AvroDomainValidate.Config("registry", null, null,
                List.of(entry("$.x", 1L, check(List.of("STRING", "string"), "true", "m")))));
        Assertions.assertThat(error).hasMessageContaining("no service named 'registry'");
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
        Throwable error = bindsFine(new AvroDomainValidate.Config("registry", null, null,
                List.of(entry("$.x", 1L,
                        check("string", "true", "m1"),
                        check("int", "true", "m2"),
                        check("null", "true", "m3")))));
        Assertions.assertThat(error).hasMessageContaining("no service named 'registry'");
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
        List<AvroDomainValidate.Validation> many = new java.util.ArrayList<>();
        for (int i = 0; i < 101; i++) {
            many.add(entry("$.x" + i, 0L, check("string", "true", "m")));
        }
        // 100+ entries warn, they do not fail — binding reaches the service lookup
        Throwable error = bindsFine(new AvroDomainValidate.Config("registry", null, null, many));
        Assertions.assertThat(error).hasMessageContaining("no service named 'registry'");
    }
}
