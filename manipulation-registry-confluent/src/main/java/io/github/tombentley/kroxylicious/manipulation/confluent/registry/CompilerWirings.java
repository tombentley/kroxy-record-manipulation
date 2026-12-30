/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.confluent.registry;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.config.SchemaRegistryClientFactoryConfig;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;

/**
 * Shared wiring of a bound {@code compilerDefaults} entry to the loaded compiler it names — the two-phase
 * contract, exactly once per scope, before first use. The filter-wide scope binds on the service's
 * configuration and initialises at client creation; the step scope binds on a step's configuration and
 * initialises at the step's configure time. The two scopes share this code so the initialisation semantics —
 * {@code initialize(boundConfig)} producing the opaque, value-equal wiring token, then {@code create(token)}
 * producing the compiling instance — cannot drift apart. Failure messages name the entry and the scope; the
 * enumerated (factory) instance is never used for work.
 */
public final class CompilerWirings {

    private CompilerWirings() {
        // shared constants and static methods
    }

    /**
     * Initialises a bound wiring exactly once — {@code initialize(boundConfig)} then {@code create(token)} —
     * failing startup with a {@link PluginConfigurationException} naming the entry and the scope when either
     * phase fails. Callers invoke this in configured order, after all entries of the scope have been
     * validated, so a misconfigured scope fails before any initialisation happens.
     * @param compiler the loaded compiler the entry binds to (never null)
     * @param entry the bound {@code compilerDefaults} entry (never null)
     * @param scope the scope the entry was bound in, for failure messages (e.g. {@code filter-wide} or {@code step})
     * @return the compiling instance the wiring produces (never null); wirings are wiring-neutral and the
     *         configured knobs ride {@code ParseOptions.formatLimits}, so callers may discard the instance —
     *         creation still happens, exactly once, to validate the wiring before first use
     * @throws PluginConfigurationException when either phase fails, or a phase returns null
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null tokens; fail with a legible message
    public static SchemaCompiler wire(SchemaCompiler compiler, SchemaRegistryClientFactoryConfig.CompilerDefault entry,
                                      String scope) {
        final CompilerInitialization token;
        try {
            token = compiler.initialize(entry.config());
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin() + "' in the " + scope
                    + " scope failed to initialize schema compiler " + SchemaCompilers.describe(compiler)
                    + ": " + e.getMessage(), e);
        }
        if (token == null) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin() + "' in the " + scope
                    + " scope failed to initialize schema compiler " + SchemaCompilers.describe(compiler)
                    + ": initialize returned a null wiring token");
        }
        final SchemaCompiler created;
        try {
            created = compiler.create(token);
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin() + "' in the " + scope
                    + " scope failed to create the schema compiler " + SchemaCompilers.describe(compiler)
                    + ": " + e.getMessage(), e);
        }
        if (created == null) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin() + "' in the " + scope
                    + " scope failed to create the schema compiler " + SchemaCompilers.describe(compiler)
                    + ": create returned a null instance");
        }
        return created;
    }
}
