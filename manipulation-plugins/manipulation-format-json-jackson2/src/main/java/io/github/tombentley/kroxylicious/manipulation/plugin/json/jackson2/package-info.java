/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The JSON format plugin for record manipulation: a Jackson 2 codec for the payload-scope SPI, and the shared
 * machinery for the JSON operations shipped with it.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec} reads and writes
 * <a href="https://www.rfc-editor.org/rfc/rfc8259">RFC 8259</a> documents as Jackson 2 {@code JsonNode} trees,
 * tagged with the codec's own class and a null schema key (JSON is schemaless).
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ReadJson ReadJson} is the JSON
 * arm of the payload pipeline's read stage, discovered by the proxy runtime as a {@code @Plugin} of the SPI's
 * {@code PayloadTransformService} plugin type (listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService};
 * the plugin type name is {@code ReadJson}). It parses a member exactly once — either a
 * {@code Payload.Bytes} (schemaless: no schema anywhere, the new capability the fused head could not
 * express) or a {@code Payload.SchemaTagged} of raw type JSON with the resolved schema riding it (the
 * validating artifact is never read — validation belongs to {@code SchemaValidation}) — and produces a
 * {@code Payload.Tree} tagged for the member's framing, retaining the original member bytes verbatim.
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.WriteJson WriteJson} is the JSON
 * arm of the write stage (the plugin type name is {@code WriteJson}): no knobs in v1 — the canonical strict
 * encoder re-tags an unframed member (the boundary re-encodes canonically), a framed member transits
 * reference-identical, the identity rides verbatim, and no registry is named anywhere. Both are configured
 * payload-scope plugins — typically nested under an {@code ApplyTo}/{@code Chain}. The transformations ship in
 * their own packages alongside this one —
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.propertydeletion.JsonPropertyDeletion}
 * removes the properties named by configured JSONPaths,
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication.JsonPatchApplication}
 * applies a configured <a href="https://www.rfc-editor.org/rfc/rfc6902">RFC 6902</a> JSON Patch document, and
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction.JsonRedaction}
 * masks the positions selected by configured Tier-0 path programs with a configured JSON replacement, spliced
 * verbatim — typically nested under an {@code ApplyTo} record-scope step.</p>
 *
 * <p>The same package also holds the built-in {@code JSON} schema compiler —
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.ApplyTo;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.Chain;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.SchemaValidation;
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler}, a
 * {@code SchemaCompiler} plugin whose artifact is a {@code PayloadParser<JsonNode>} — and its artifact
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaParser}, one object
 * owning strict parse and schema check on the one strict mapper this package builds (pinned
 * {@code StreamReadConstraints}, shared with the codec — the two cannot drift). Non-conformance is data:
 * problems carry a keyword code, an RFC 6901 locator, and a message synthesized from the keyword; never the
 * validator's text, never payload content.</p>
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li>Trees read through {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec}
 *       are tagged {@code (JsonCodec.class, null)}; a chain of JSON steps that all read through this codec passes
 *       one parsed tree along without re-encoding (the zero-marshalling rule) — the encoding happens at most
 *       once, when the payload is first {@code bytes()}-read. Trees produced by
 *       {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ReadJson ReadJson} carry the
 *       shell for their member's framing — tagged {@code (ConfluentJsonCodec.class, id)},
 *       {@code (HeaderJsonCodec.class, id)} or {@code (JsonCodec.class, null)} — which downstream steps reuse
 *       the same way; one tree per member across the chain.</li>
 *   <li>Parsing is strict: UTF-8 only (a single leading BOM is tolerated), no trailing content, no duplicate
 *       keys, and floating-point numbers are materialised as {@link java.math.BigDecimal} so re-encoding an
 *       edited tree does not reformat unrelated numbers. Proxy Users can relax the mapper per step with the
 *       {@code readFeatures}/{@code deserializationFeatures} override maps (validated at configuration time;
 *       see {@code FeatureConfigurations}).</li>
 *   <li>A step whose JSONPath matches nothing returns its input payload <em>reference-identical</em> — the
 *       "no change" signal the pipeline composes on.</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication.JsonPatchApplication} validates the
 *       patch at configuration time (array of operation objects; the six RFC 6902 operations only; RFC 6901
 *       pointer syntax) and applies it to a copy of the document — a payload carried as a tree is never modified
 *       in place; any application failure fails the step with the operation and pointer named. A patch that
 *       changes nothing is carried reference-identical.</li>
 *   <li>Prefer one flavour of a format per deployment: flavours of one encoding must never coexist on one
 *       classpath (plugin names would collide), and trees are not portable across flavours.</li>
 * </ul>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
