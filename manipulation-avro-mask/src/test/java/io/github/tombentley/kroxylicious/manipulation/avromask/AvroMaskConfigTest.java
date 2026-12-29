/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.avromask;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;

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

    private static AvroMask.Mask mask(String path, String withLiteral) {
        return new AvroMask.Mask(path, json(withLiteral), null);
    }

    private static AvroMask.Config config(List<AvroMask.Mask> masks) {
        return new AvroMask.Config("registry", null, null, masks);
    }

    private static void assertConfigFailure(AvroMask.Config config, String... expectedFragments) {
        Assertions.assertThatThrownBy(() -> new AvroMask().configure(config, failingContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .satisfies(e -> {
                    for (String fragment : expectedFragments) {
                        Assertions.assertThat(e.getMessage()).contains(fragment);
                    }
                });
    }

    @Test
    void missingServiceIsAStartupFailure() {
        AvroMask.Config config = new AvroMask.Config(null, null, null, List.of(mask("$.s", "\"x\"")));

        assertConfigFailure(config, "service");
    }

    @Test
    void blankServiceIsAStartupFailure() {
        AvroMask.Config config = new AvroMask.Config("   ", null, null, List.of(mask("$.s", "\"x\"")));

        assertConfigFailure(config, "service");
    }

    @Test
    void missingMasksIsAStartupFailure() {
        AvroMask.Config config = new AvroMask.Config("registry", null, null, null);

        assertConfigFailure(config, "masks");
    }

    @Test
    void emptyMasksIsAStartupFailure() {
        AvroMask.Config config = new AvroMask.Config("registry", null, null, List.of());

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
        AvroMask.Config config = config(List.of(new AvroMask.Mask("   ", json("\"x\""), null)));

        assertConfigFailure(config, "masks[0].path");
    }

    @Test
    void uncompilablePathIsAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(mask("$.[", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "$.[");
    }

    @Test
    void negativeArrayIndexIsAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(mask("$.a[-1]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void predicatePathOutsideTheTier0GrammarIsAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(mask("$.a[?(@.b == 1)]", "\"x\"")));

        assertConfigFailure(config, "masks[0].path", "does not compile");
    }

    @Test
    void missingReplacementIsAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(new AvroMask.Mask("$.s", null, null)));

        assertConfigFailure(config, "masks[0]", "with");
    }

    @Test
    void bothReplacementsAreAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(new AvroMask.Mask("$.s", json("\"x\""), "AAEC")));

        assertConfigFailure(config, "masks[0]", "mutually exclusive");
    }

    @Test
    void invalidBase64IsAStartupFailureNamingTheEntry() {
        AvroMask.Config config = config(List.of(new AvroMask.Mask("$.s", null, "!!!not-base64!!!")));

        assertConfigFailure(config, "masks[0].withBase64", "base64");
    }

    @Test
    void withBase64AloneIsAcceptedAtBindingTime() {
        // gets past the masks binding and fails on service resolution, proving the entry was accepted
        AvroMask.Config config = config(List.of(new AvroMask.Mask("$.s", null, "AAECAw==")));

        Assertions.assertThatThrownBy(() -> new AvroMask().configure(config, nullServiceContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("resolved to null");
    }

    @Test
    void withExplicitNullLiteralIsAPresentReplacement() {
        // YAML `with: null` binds as NullNode — a present replacement (into nullable positions), not an absent key
        AvroMask.Config config = config(List.of(new AvroMask.Mask("$.s", MAPPER.nullNode(), null)));

        Assertions.assertThatThrownBy(() -> new AvroMask().configure(config, nullServiceContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("resolved to null");
    }

    @Test
    void blankTreeTypeIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroMask.Config("registry", "   ", null,
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType");
    }

    @Test
    void negativeAvroMaxDecodedItemsIsAStartupFailure() {
        Assertions.assertThatThrownBy(() -> new AvroMask.Config("registry", null, -1,
                List.of(mask("$.s", "\"x\""))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("avroMaxDecodedItems");
    }
}
