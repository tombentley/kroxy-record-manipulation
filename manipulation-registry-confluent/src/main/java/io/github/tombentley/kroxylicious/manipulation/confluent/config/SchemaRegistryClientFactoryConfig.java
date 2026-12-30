/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.confluent.config;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;

/**
 * Configuration for the {@code SchemaRegistryClientFactory} named service — the YAML block under
 * {@code services:} for the {@code SchemaRegistryClientFactory}. These classes are the Proxy User-facing
 * configuration contract; the factory implementation class is not.
 *
 * @param url the base URL of the registry, e.g. {@code https://kafka-schema-registry.example.com} (required);
 *        a base path is preserved (e.g. {@code https://host/apis/ccompat/v7}); a query string, fragment or
 *        userinfo are rejected
 * @param basicAuthUserInfo optional HTTP Basic credentials as {@code user:password} — stored in plaintext,
 *        see the note on the factory class
 * @param requestTimeout optional per-request timeout (default 2s); spellings like {@code 2s}, {@code 500ms}
 * @param maxCacheEntries optional maximum number of cached entries — schemas and known-bad ids — evicting least-recently-used first (default 1024)
 * @param negativeCacheTtl optional duration to cache "schema id not registered" (404) and registry-content
 *        (unparseable/uncompilable) responses as known-bad ids (default 30s; 0s disables); both count
 *        toward {@code maxCacheEntries}; a per-flavor compile failure is recorded on the positively cached
 *        entry (no TTL) — re-fetches never recompile a recorded failure
 * @param compilerDefaults optional filter-wide compiler wirings — one {@link CompilerDefault} per enumerated
 *        compiler to bind; unbound compilers run on their built-in defaults and are never initialised
 */
public record SchemaRegistryClientFactoryConfig(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String url,
                                                @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String basicAuthUserInfo,
                                                @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration requestTimeout,
                                                @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer maxCacheEntries,
                                                @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration negativeCacheTtl,
                                                @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<CompilerDefault> compilerDefaults) {

    /**
     * Defensively copies the wiring list; rejects null entries.
     */
    public SchemaRegistryClientFactoryConfig {
        if (compilerDefaults != null) {
            for (CompilerDefault entry : compilerDefaults) {
                Objects.requireNonNull(entry, "compilerDefaults must not contain null entries");
            }
        }
        compilerDefaults = compilerDefaults == null ? null : List.copyOf(compilerDefaults);
    }

    /**
     * One {@code compilerDefaults} entry: the enumerated {@link SchemaCompiler} to wire, and the configuration
     * bound to it. The {@code plugin} member names the plugin implementation; {@code config} is bound by the
     * proxy's configuration parser, strictly, against that plugin's {@code @Plugin(configType = …)}.
     * @param plugin the SchemaCompiler plugin implementation name (required, never empty); resolved at
     *               configuration-parse time — a name naming no loaded compiler fails startup
     * @param config the compiler's own configuration (required); strictly bound at parse time against that
     *               plugin's configuration type — an unknown key or a missing/unbindable block fails configuration
     *               parse before the service is created; use {@code {}} for a compiler whose configuration is empty
     */
    public record CompilerDefault(@JsonProperty(required = true) @PluginImplName(SchemaCompiler.class) String plugin,
                                  @JsonProperty(required = true) @PluginImplConfig(implNameProperty = "plugin") Object config) {

        /**
         * Applies defaults and validates the members.
         */
        public CompilerDefault {
            Objects.requireNonNull(plugin, "compilerDefaults[].plugin must not be null");
            if (plugin.isEmpty()) {
                throw new IllegalArgumentException("compilerDefaults[].plugin must not be empty");
            }
            Objects.requireNonNull(config,
                    "compilerDefaults[].config must not be null for plugin '" + plugin
                            + "'; write config: {} for a compiler whose configuration block is empty");
        }
    }
}
