/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

class SchemaRegistryClientFactoryTest {

    private static final URI DUMMY = URI.create("http://127.0.0.1:1");

    private final SchemaRegistryClientFactory factory = new SchemaRegistryClientFactory();

    /** Matches no plugins; the factory under test does not use the context. */
    private static final ServiceInitializationContext NO_PLUGINS = new ServiceInitializationContext() {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new IllegalStateException("no plugins registered: " + implementationName);
        }

        @Override
        public <P> java.util.Set<String> pluginImplementationNames(Class<P> pluginClass) {
            return java.util.Set.of();
        }
    };

    /** A fake context reporting a fixed name → instance map, as the runtime's registry would. */
    private static ServiceInitializationContext fakeContext(Map<String, SchemaCompiler> byName) {
        return new ServiceInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                SchemaCompiler found = byName.get(implementationName);
                if (found == null) {
                    throw new IllegalStateException("no plugin named: " + implementationName);
                }
                return pluginClass.cast(found);
            }

            @Override
            public <P> java.util.Set<String> pluginImplementationNames(Class<P> pluginClass) {
                return byName.keySet();
            }
        };
    }

    /** A tiny in-test appender capturing formatted messages (log4j2 2.26 carries no ListAppender in log4j-core). */
    private static final class TestAppender extends org.apache.logging.log4j.core.appender.AbstractAppender {
        private final List<String> messages = new java.util.concurrent.CopyOnWriteArrayList<>();

        private TestAppender() {
            super("test", null, null);
        }

        @Override
        public void append(org.apache.logging.log4j.core.LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }

        List<String> messages() {
            return List.copyOf(messages);
        }
    }

    /** Runs {@code action} capturing the formatted messages logged by the factory's logger. */
    private static List<String> capturedLogs(Runnable action) {
        org.apache.logging.log4j.core.Logger logger = (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
                .getLogger(SchemaRegistryClientFactory.class);
        TestAppender appender = new TestAppender();
        appender.start();
        logger.addAppender(appender);
        // log4j2's default configuration logs at ERROR — the factory logs at INFO
        org.apache.logging.log4j.Level previousLevel = logger.getLevel();
        logger.setLevel(org.apache.logging.log4j.Level.INFO);
        try {
            action.run();
        }
        finally {
            logger.setLevel(previousLevel != null ? previousLevel : org.apache.logging.log4j.Level.ERROR);
            logger.removeAppender(appender);
        }
        return appender.messages();
    }

    @Test
    void enumeratesCompilersThroughTheContextAndLogsThemOnce() {
        FixtureCompiler avro = new FixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        // a different class for the JSON flavor — the enumerator de-duplicates by class, so distinct flavors need distinct classes
        FixtureCompilerB json = new FixtureCompilerB("JSON", TreeType.Jackson2.INSTANCE);
        // the runtime reports a class under both its simple and its fully qualified name — it must be used once
        Map<String, SchemaCompiler> byName = new HashMap<>();
        byName.put("FixtureCompiler", avro);
        byName.put(FixtureCompiler.class.getName(), avro);
        byName.put("json", json);
        List<String> logs = capturedLogs(() -> {
            try (var client = factory.create(config(DUMMY.toString()), fakeContext(byName))) {
                Assertions.assertThat(client).isNotNull();
            }
        });
        String avroDescribe = FixtureCompiler.class.getName() + " (code source:";
        List<String> avroLines = logs.stream().filter(line -> line.contains(avroDescribe)).toList();
        Assertions.assertThat(avroLines).hasSize(1); // one line per distinct class — the double name is de-duplicated
        Assertions.assertThat(avroLines.get(0))
                .contains("AVRO").contains("avro-generic").contains("code source:");
        Assertions.assertThat(logs.stream().filter(line -> line.contains("jackson2")).toList())
                .hasSize(1)
                .first()
                .satisfies(line -> Assertions.assertThat(line).contains("JSON").contains("code source:"));
    }

    @Test
    void duplicateCapabilityFailsStartupNamingBothClassesAndCodeSources() {
        FixtureCompiler first = new FixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE);
        FixtureCompilerB second = new FixtureCompilerB("AVRO", TreeType.AvroGeneric.INSTANCE);
        Map<String, SchemaCompiler> byName = new HashMap<>();
        byName.put("first", first);
        byName.put("second", second);
        Assertions.assertThatThrownBy(() -> factory.create(config(DUMMY.toString()), fakeContext(byName)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining(FixtureCompiler.class.getName())
                .hasMessageContaining(FixtureCompilerB.class.getName())
                .hasMessageContaining("code source");
    }

    @Test
    void noCompilersRegisteredCreatesClientAndLogsDiagnostic() {
        List<String> logs = capturedLogs(() -> {
            try (var client = factory.create(config(DUMMY.toString()), NO_PLUGINS)) {
                Assertions.assertThat(client).isNotNull();
            }
        });
        Assertions.assertThat(logs.stream().filter(line -> line.contains("no schema compilers are registered")).toList())
                .hasSize(1);
    }

    private SchemaRegistryClientFactory.Config config(String url) {
        return new SchemaRegistryClientFactory.Config(url, null, null, null, null);
    }

    @Test
    void defaultsAreApplied() {
        try (var client = factory.create(config(DUMMY.toString()), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void basePathPrefixIsAccepted() {
        try (var client = factory.create(config("http://127.0.0.1:1/apis/ccompat/v7"), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void rejectsUrlWithoutScheme() {
        Assertions.assertThatThrownBy(() -> factory.create(config("localhost:8081/schemas"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("http or https");
    }

    @Test
    void rejectsUrlWithoutHost() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http:///path/no-host"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("host");
    }

    @Test
    void rejectsBlankUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("   "), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("url");
    }

    @Test
    void rejectsUserinfoInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://user:pass@127.0.0.1:1"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("basicAuthUserInfo");
    }

    @Test
    void rejectsQueryInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://127.0.0.1:1?token=abc"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("query");
    }

    @Test
    void rejectsFragmentInUrl() {
        Assertions.assertThatThrownBy(() -> factory.create(config("http://127.0.0.1:1#section"), NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("fragment");
    }

    @Test
    void rejectsBlankBasicAuthUserInfo() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), "   ", null, null, null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("basicAuthUserInfo");
    }

    @Test
    void rejectsNonPositiveRequestTimeout() {
        var zero = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ZERO, null, null);
        Assertions.assertThatThrownBy(() -> factory.create(zero, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("requestTimeout");
        var negative = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ofMillis(-1), null, null);
        Assertions.assertThatThrownBy(() -> factory.create(negative, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("requestTimeout");
    }

    @Test
    void rejectsSubMillisecondRequestTimeout() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, Duration.ofNanos(1_500_000 - 1), null,
                null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("sub-millisecond");
    }

    @Test
    void rejectsNegativeNegativeCacheTtl() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ofMillis(-1));
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("negativeCacheTtl");
    }

    @Test
    void rejectsSubMillisecondNegativeCacheTtl() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ofNanos(1));
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("sub-millisecond");
    }

    @Test
    void zeroNegativeCacheTtlDisablesNegativeCaching() {
        try (var client = factory.create(
                new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, null, Duration.ZERO), NO_PLUGINS)) {
            Assertions.assertThat(client).isNotNull();
        }
    }

    @Test
    void rejectsMaxCacheEntriesBelowOne() {
        var config = new SchemaRegistryClientFactory.Config(DUMMY.toString(), null, null, 0, null);
        Assertions.assertThatThrownBy(() -> factory.create(config, NO_PLUGINS))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("maxCacheEntries");
    }
}
