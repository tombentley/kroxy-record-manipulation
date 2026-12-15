/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Compile-time registry schema infrastructure, shared by the validation helpers, the registry client and
 * the (future) framed codecs.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaEntry SchemaEntry}
 * is an <strong>open container</strong>: the schema id, the registry-reported raw type <em>verbatim</em>
 * (string dispatch — never an enum) and an opaque compiled artifact, read only through
 * {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaEntry#compiledAs(Class)}.
 * {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaCompiler SchemaCompiler}
 * is the open extension point — a new registry schema type (Protobuf, XSD, OpenAPI, …) is a registrant,
 * not a code path. {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.AvroSchemaCompiler AvroSchemaCompiler}
 * and {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.JsonSchemaCompiler JsonSchemaCompiler}
 * are the built-ins (until format modules exist); the registry client resolves the compiler for the raw
 * type at fetch time, so compilation happens once per id, not per record. A raw type with no compiler
 * yields an entry with no compiled artifact — every consumer fails it permanent, naming the raw type.</p>
 *
 * <p>The registry client lives here too — asynchronous fetching on an internal executor (never on the
 * caller's thread; concurrent callers for one uncached id coalesce onto a single fetch and compile),
 * caching and compile-at-fetch-time — so codecs and the enforcer share one view of the registry:
 * one id space, one compile path, one set of failure types.
 * 404s and registry-content failures (an unusable response or schema) are cached for {@code negativeCacheTtl}
 * — the latter as poison entries — while transport failures (unreachable, 5xx) are never cached.</p>
 *
 * <p>Apicurio ccompat is configuration, not classes: ccompat serves the same 4-byte {@code CONFLUENT_PAYLOAD}
 * framing and the same {@code /schemas/ids/{id}} surface, keyed by {@code contentId} (default) or
 * {@code globalId} (v2-era mode) — the id space is the registry's, not this package's. The Apicurio v2
 * 8-byte framing is a different envelope and is deliberately unsupported.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
