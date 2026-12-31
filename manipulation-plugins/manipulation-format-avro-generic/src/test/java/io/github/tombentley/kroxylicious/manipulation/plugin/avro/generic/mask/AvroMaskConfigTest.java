/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.mask;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroMaskConfig;

/**
 * Startup behaviour: configuration is bound and validated before the registry is ever consulted. Every
 * rejection is a {@link PluginConfigurationException} naming the entry. A {@code serviceClient} that fails
 * the test if invoked proves the binders ran first.
 */
class AvroMaskConfigTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Thrown by the context's serviceClient to prove it was not reached. */
    private static final class ServiceClientInvoked extends RuntimeException {
    }

    private static PayloadInitializationContext failingContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new ServiceClientInvoked();
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new ServiceClientInvoked();
            }
        };
    }

    /** A context that returns null for the service — configure() gets past binding and fails on resolution. */
    private static PayloadInitializationContext nullServiceContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new ServiceClientInvoked();
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                return null;
            }
        };
    }

    private static JsonNode json(String literal) {
        try {
            return MAPPER.readTree(literal);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static AvroMaskConfig.Mask mask(String path, String withLiteral) {
        return new AvroMaskConfig.Mask(path, json(withLiteral), null);
    }

    private static AvroMaskConfig config(List<AvroMaskConfig.Mask> masks) {
        return new AvroMaskConfig(null, null, masks);
    }

    private static void assertConfigFailure(AvroMaskConfig config, String... expectedFragments) {
        Assertions.assertThatThrownBy(() -> new AvroMask().configure(config, failingContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .satisfies(e -> {
                    for (String fragment : expectedFragments) {
                        Assertions.assertThat(e.getMessage()).contains(fragment);
                    }
                });
    }

    @Test
    void missingMasksIsAStartupFailure() {
        AvroMaskConfig config = new AvroMaskConfig(null, null, null);

        assertConfigFailure(config, "masks");
    }

    @Test
    void emptyMasksIsAStartupFailure() {
        AvroMaskConfig config = new AvroMaskConfig(null, null, List.of());

        assertConfigFailure(config, "masks", "empty");
    }

    @Test
    void nullMaskEntryIsAStartupFailureAtBinding() {
        Assertions.assertThatThrownBy(() -> config(java.util.Arrays.asList(mask("$.s", "\"x\""), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("masks[1]");
    }

    @Test
    void blankPathIsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("   ", json("\"x\""), null)));

        assertConfigFailure(config, "masks[0].path");
    }

    @Test
    void uncompilablePathIsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(mask("$.[", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "$.[");
    }

    @Test
    void negativeArrayIndexIsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(mask("$.a[-1]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void predicatePathOutsideTheTier0GrammarIsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(mask("$.a[?(@.b == 1)]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void missingReplacementIsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("$.s", null, null)));

        assertConfigFailure(config, "masks[0]", "with");
    }

    @Test
    void bothReplacementsAreAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("$.s", json("\"x\""), "AAEC")));

        assertConfigFailure(config, "masks[0]", "mutually exclusive");
    }

    @Test
    void invalidBase64IsAStartupFailureNamingTheEntry() {
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("$.s", null, "!!!not-base64!!!")));

        assertConfigFailure(config, "masks[0].withBase64", "base64");
    }

    @Test
    void withBase64AloneIsAcceptedAtBindingTime() {
        // the mask entry binds without complaint — configuration is a pure binding exercise, the registry
        // is never consulted
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("$.s", null, "AAECAw==")));

        Assertions.assertThatCode(() -> new AvroMask().configure(config, nullServiceContext()))
                .doesNotThrowAnyException();
    }

    @Test
    void withExplicitNullLiteralIsAPresentReplacement() {
        // YAML `with: null` binds as NullNode — a present replacement (into nullable positions), not an absent key
        AvroMaskConfig config = config(List.of(new AvroMaskConfig.Mask("$.s", MAPPER.nullNode(), null)));

        Assertions.assertThatCode(() -> new AvroMask().configure(config, nullServiceContext()))
                .doesNotThrowAnyException();
    }

    @Test
    void blankTreeTypeIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroMaskConfig("   ", null,
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType");
    }

    @Test
    void anUnsupportedEncodingIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroMaskConfig(null, "yaml",
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("encoding");
    }
}
