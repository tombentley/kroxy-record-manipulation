/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.core.service.ServiceFactory;

/**
 * A named, shared service instance created at startup and closed with the filter. Other plugins refer to
 * the service by {@code name} instead of configuring their own instance.
 *
 * @param name the name other plugins use to refer to this service; must be unique within this filter's config
 * @param type the service plugin implementation, by plugin implementation name
 * @param config the service plugin's own configuration; understood only by that plugin
 */
public record NamedService(@JsonProperty(required = true) String name,
                           @JsonProperty(required = true) @PluginImplName(ServiceFactory.class) String type,
                           @PluginImplConfig(implNameProperty = "type") Object config) {}
