/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config;

/**
 * Configuration for the {@code WriteJson} plugin. No knobs in v1 — the canonical strict mapper is the only encoder; an
 * unrecognised key fails binding (the proxy's binding mapper rejects unknown properties for records).
 */
public record WriteJsonConfig() {}
