/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;

/**
 * Startup behaviour: configuration is bound and validated before the registry is ever consulted. Every
 * rejection is a {@link PluginConfigurationException} naming the entry. A {@code serviceClient} that fails
 * the test if invoked proves the binders ran first.
 */
class AvroRedactionConfigTest {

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

    private static AvroRedactionConfig.Mask mask(String path, String withLiteral) {
        return new AvroRedactionConfig.Mask(path, json(withLiteral), null);
    }

    private static AvroRedactionConfig config(List<AvroRedactionConfig.Mask> masks) {
        return new AvroRedactionConfig(null, null, masks);
    }

    private static void assertConfigFailure(AvroRedactionConfig config, String... expectedFragments) {
        Assertions.assertThatThrownBy(() -> new AvroRedaction().configure(config, failingContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .satisfies(e -> {
                    for (String fragment : expectedFragments) {
                        Assertions.assertThat(e.getMessage()).contains(fragment);
                    }
                });
    }

    @Test
    void missingMasksIsAStartupFailure() {
        AvroRedactionConfig config = new AvroRedactionConfig(null, null, null);

        assertConfigFailure(config, "masks");
    }

    @Test
    void emptyMasksIsAStartupFailure() {
        AvroRedactionConfig config = new AvroRedactionConfig(null, null, List.of());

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
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("   ", json("\"x\""), null)));

        assertConfigFailure(config, "masks[0].path");
    }

    @Test
    void uncompilablePathIsAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(mask("$.[", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "$.[");
    }

    @Test
    void negativeArrayIndexIsAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(mask("$.a[-1]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void predicatePathOutsideTheTier0GrammarIsAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(mask("$.a[?(@.b == 1)]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void missingReplacementIsAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("$.s", null, null)));

        assertConfigFailure(config, "masks[0]", "with");
    }

    @Test
    void bothReplacementsAreAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("$.s", json("\"x\""), "AAEC")));

        assertConfigFailure(config, "masks[0]", "mutually exclusive");
    }

    @Test
    void invalidBase64IsAStartupFailureNamingTheEntry() {
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("$.s", null, "!!!not-base64!!!")));

        assertConfigFailure(config, "masks[0].withBase64", "base64");
    }

    @Test
    void withBase64AloneIsAcceptedAtBindingTime() {
        // the mask entry binds without complaint — configuration is a pure binding exercise, the registry
        // is never consulted
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("$.s", null, "AAECAw==")));

        Assertions.assertThatCode(() -> new AvroRedaction().configure(config, nullServiceContext()))
                .doesNotThrowAnyException();
    }

    @Test
    void withExplicitNullLiteralIsAPresentReplacement() {
        // YAML `with: null` binds as NullNode — a present replacement (into nullable positions), not an absent key
        AvroRedactionConfig config = config(List.of(new AvroRedactionConfig.Mask("$.s", MAPPER.nullNode(), null)));

        Assertions.assertThatCode(() -> new AvroRedaction().configure(config, nullServiceContext()))
                .doesNotThrowAnyException();
    }

    @Test
    void blankTreeTypeIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroRedactionConfig("   ", null,
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType");
    }

    @Test
    void anUnsupportedEncodingIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroRedactionConfig(null, "yaml",
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("encoding");
    }
}
