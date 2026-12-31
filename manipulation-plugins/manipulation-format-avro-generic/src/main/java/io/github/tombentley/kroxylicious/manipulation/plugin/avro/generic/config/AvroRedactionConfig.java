/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Configuration for the {@code AvroRedaction} plugin.
 * @param treeType optional tree-type token pinning the AVRO flavor to mask against (matched
 *        case-insensitively against the flavors the member's entry carries, e.g. {@code avro-generic});
 *        absent: the member's entry must carry exactly one flavor — more than one fails the member
 *        permanently naming the candidates (pin to one, or load one compiler per raw type). An unknown
 *        token fails the first member, at record time, naming the token and the flavors the entry carries
 * @param encoding optional; the wire encoding of an <em>unframed</em> member this step masks — {@code binary}
 *        or {@code json}. Only consulted when the member carries no framing descriptor: a framed member's
 *        encoding is observed from the carried framing. Required in effect (not in syntax) for an unframed
 *        member whose positions match: an unframed member's carried encoding is not observable through the
 *        payload contract, and guessing would corrupt the re-encoded bytes — the masking fails permanently
 *        naming this key instead. Framed members never look at it
 * @param masks the entries (required, at least one); see the class Javadoc for the entry shape
 */
@edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored masks list is a defensive unmodifiable copy made in the compact constructor")
public record AvroRedactionConfig(@JsonProperty @Nullable String treeType,
                                  @JsonProperty @Nullable String encoding,
                                  @JsonProperty @Nullable List<Mask> masks) {

    /** Normalises and validates the members at binding time. */
    public AvroRedactionConfig {
        if (encoding != null) {
            encoding = encoding.trim().toLowerCase(java.util.Locale.ROOT);
            if (!encoding.equals("binary") && !encoding.equals("json")) {
                throw new PluginConfigurationException(
                        "encoding must be 'binary' or 'json'; was '" + encoding + "'");
            }
        }
        if (treeType != null) {
            treeType = treeType.trim().toLowerCase(java.util.Locale.ROOT);
            if (treeType.isEmpty()) {
                throw new PluginConfigurationException(
                        "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
            }
        }
        if (masks != null) {
            for (int i = 0; i < masks.size(); i++) {
                if (masks.get(i) == null) {
                    throw new PluginConfigurationException("masks[" + i + "] must not be null");
                }
            }
            masks = List.copyOf(masks);
        }
    }

    /**
     * One configured mask entry: a path and the replacement. Exactly one of {@code with} / {@code withBase64}
     * must be present — both or neither fails configuration.
     * @param path the selector (the path-selection Tier-0 grammar; compiled at startup)
     * @param with the replacement as a YAML literal, bound as a Jackson {@code JsonNode} and coerced per
     *        position schema (see the class Javadoc); an explicit YAML {@code null} is the literal for
     *        replacing with Avro null, which coerces only into nullable positions
     * @param withBase64 the replacement as a base64-encoded byte string, for {@code bytes} and {@code fixed}
     *        positions (length checked against the fixed size); decoded at startup
     */
    public record Mask(@JsonProperty @Nullable String path,
                       @JsonProperty("with") @Nullable JsonNode with,
                       @JsonProperty @Nullable String withBase64) {}
}
