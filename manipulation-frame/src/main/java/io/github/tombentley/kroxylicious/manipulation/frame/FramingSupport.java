/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.avro.Schema;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ConfluentAvroGenericCodec;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ConfluentAvroJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.HeaderAvroGenericCodec;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.HeaderAvroJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.ConfluentJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.HeaderJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * Shared machinery for the deframing and re-framing steps: framing token handling, tree-type (flavor) selection
 * and the family → shell-class construction matrix. Not public — both plugins live in this module.
 */
final class FramingSupport {

    /** The family token for the magic-byte envelope. */
    static final String CONFLUENT = "confluent";

    /** The family token for the header-carried id. */
    static final String HEADER = "header";

    /** The raw schema type string the registry reports for Avro schemas. */
    static final String RAW_AVRO = "AVRO";

    /** The raw schema type string the registry reports for JSON schemas. */
    static final String RAW_JSON = "JSON";

    private FramingSupport() {
    }

    /**
     * Normalises and validates a {@code framing:} token.
     * @param framing the configured token (never blank)
     * @return the normalised token
     * @throws PluginConfigurationException for an unknown token — including {@code glue}, which names a family
     *         that would live in its own module, deliberately never mapped onto Confluent
     */
    static String framingToken(String framing) {
        String token = framing.trim().toLowerCase(Locale.ROOT);
        if (CONFLUENT.equals(token) || HEADER.equals(token)) {
            return token;
        }
        if ("glue".equals(token)) {
            throw new PluginConfigurationException(
                    "framing 'glue' is not served by this module; AWS Glue framing would be manipulation-framing-glue "
                            + "(a different envelope, SigV4, its own shells) — only 'confluent' and 'header' are supported here");
        }
        throw new PluginConfigurationException(
                "framing '" + framing + "' is not supported; expected 'confluent' (magic byte) or 'header' (id in a record header)");
    }

    /**
     * Normalises and validates a {@code treeType:} token.
     * @param treeType the configured token, or null
     * @return the normalised token, or null when {@code treeType} was null
     * @throws PluginConfigurationException for a blank token
     */
    static @edu.umd.cs.findbugs.annotations.Nullable String treeTypeToken(@edu.umd.cs.findbugs.annotations.Nullable String treeType) {
        if (treeType == null) {
            return null;
        }
        String token = treeType.trim().toLowerCase(Locale.ROOT);
        if (token.isEmpty()) {
            throw new PluginConfigurationException(
                    "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic or treeType: jackson2");
        }
        return token;
    }

    /**
     * Normalises and validates an {@code encoding:} token.
     * @param encoding the configured token, or null
     * @return the normalised token, or null when {@code encoding} was null
     * @throws PluginConfigurationException for a blank token or a token outside the supported set
     */
    static @edu.umd.cs.findbugs.annotations.Nullable String encodingToken(@edu.umd.cs.findbugs.annotations.Nullable String encoding) {
        if (encoding == null) {
            return null;
        }
        String token = encoding.trim().toLowerCase(Locale.ROOT);
        if (token.isEmpty()) {
            throw new PluginConfigurationException("encoding must not be blank; expected binary, json (Avro) or strict (JSON)");
        }
        if (!"binary".equals(token) && !"json".equals(token) && !"strict".equals(token)) {
            throw new PluginConfigurationException(
                    "encoding '" + encoding + "' is not supported; expected binary or json (Avro) or strict (JSON Schema)");
        }
        return token;
    }

    /**
     * The startup check: at least one schema compiler must be loaded for a framed member to mean anything at all.
     * @param loaded the compilers the registry service reports
     * @throws PluginConfigurationException when none are loaded
     */
    static void requireAnyCompilers(List<SchemaCompiler> loaded) {
        if (loaded.isEmpty()) {
            throw new PluginConfigurationException(
                    "no schema compiler is loaded — framed payloads need at least one on the proxy classpath "
                            + "(manipulation-format-avro-generic for AVRO, manipulation-format-json-jackson2 for JSON)");
        }
    }

    /**
     * Validates the {@code idHeader} against the family. Required for {@code header}; rejected for
     * {@code confluent} (the magic-byte framing carries the id inside the member's bytes).
     * @param family the normalised family token
     * @param idHeader the configured header name, or null
     * @return the header name (never null for the header family; null for confluent)
     * @throws PluginConfigurationException for a missing or misspelled header configuration
     */
    static @edu.umd.cs.findbugs.annotations.Nullable String requireIdHeader(String family,
                                                                            @edu.umd.cs.findbugs.annotations.Nullable String idHeader) {
        if (HEADER.equals(family)) {
            if (idHeader == null) {
                throw new PluginConfigurationException(
                        "idHeader must be configured for framing: header (e.g. __value_schema_id for a value, "
                                + "__key_schema_id for a key); the schema id travels in it");
            }
            return idHeader;
        }
        if (idHeader != null) {
            throw new PluginConfigurationException(
                    "idHeader is only meaningful for framing: header; the confluent framing carries the schema id "
                            + "inside the member's bytes");
        }
        return null;
    }

    /**
     * Validates the {@code idBytes} against the family. Only meaningful for {@code header};
     * {@code confluent} rejects it (the magic-byte id is always a signed int32).
     * @param family the normalised family token
     * @param idBytes the configured width, or null
     * @return the width in bytes ({@code 4} or {@code 8})
     * @throws PluginConfigurationException for a width outside 4 or 8, or for an idBytes on the confluent family
     */
    static int requireIdBytes(String family, Integer idBytes) {
        if (HEADER.equals(family)) {
            return idBytes == null ? HeaderFraming.INT32_BYTES : idBytes;
        }
        if (idBytes != null) {
            throw new PluginConfigurationException(
                    "idBytes is only meaningful for framing: header; the confluent framing carries a signed int32 id");
        }
        return HeaderFraming.INT32_BYTES;
    }

    /**
     * Resolves the flavor ({@code treeType}) for one raw schema type at record time. A configured pin must name
     * a loaded compiler for the raw type; absent a pin, exactly one loaded compiler per raw type is required —
     * ambiguous raw types fail permanently naming the candidates.
     * @param pin the configured pin, or null
     * @param loaded the compilers loaded for the raw type
     * @param rawType the raw type, for messages
     * @return the flavor to use
     * @throws io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException permanently at
     *         record time when the raw type has no loaded compiler, the pin names none, or the raw type is ambiguous
     */
    static TreeType selectTreeType(String pin, List<SchemaCompiler> loaded, String rawType) {
        if (pin != null) {
            List<SchemaCompiler> matching = loaded.stream()
                    .filter(compiler -> compiler.treeType().name().equalsIgnoreCase(pin))
                    .toList();
            if (matching.isEmpty()) {
                String supported = loaded.stream()
                        .map(compiler -> compiler.treeType().name())
                        .distinct()
                        .sorted()
                        .reduce((a, b) -> a + ", " + b)
                        .orElse("<none>");
                throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                        "treeType '" + pin + "' names no loaded " + rawType + " schema compiler; supported tree types: "
                                + supported);
            }
            if (matching.size() > 1) {
                throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                        "treeType '" + pin + "' is reported by more than one loaded " + rawType
                                + " compiler — token names are unique across loaded compilers");
            }
            return matching.get(0).treeType();
        }
        if (loaded.isEmpty()) {
            throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                    "no loaded schema compiler for raw schema type '" + rawType + "'; no schema compilers are loaded");
        }
        if (loaded.size() > 1) {
            String candidates = loaded.stream()
                    .map(compiler -> compiler.treeType().name())
                    .distinct()
                    .sorted()
                    .reduce((a, b) -> a + ", " + b)
                    .orElse("<none>");
            throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                    "more than one " + rawType + " schema compiler is loaded (" + candidates
                            + "); configure treeType to name the flavor, or remove one from the classpath");
        }
        return loaded.get(0).treeType();
    }

    /**
     * The flavors named by the pin, validated at configuration time against the loaded compilers (an unknown
     * pinned token or an ambiguous raw type fails startup, not the first record).
     * @param pin the configured pin, or null
     * @param loaded all loaded compilers
     * @throws PluginConfigurationException for an unknown pinned token
     */
    static void checkPinAtStartup(String pin, List<SchemaCompiler> loaded) {
        if (pin == null) {
            return; // raw types are validated per record; unknown raw types fail there, naming the type
        }
        List<SchemaCompiler> matching = loaded.stream()
                .filter(compiler -> compiler.treeType().name().equalsIgnoreCase(pin))
                .toList();
        if (matching.isEmpty()) {
            String supported = loaded.stream()
                    .map(compiler -> compiler.treeType().name())
                    .distinct()
                    .sorted()
                    .reduce((a, b) -> a + ", " + b)
                    .orElse("<none>");
            throw new PluginConfigurationException(
                    "treeType '" + pin + "' names no loaded schema compiler; supported tree types: " + supported);
        }
        if (matching.size() > 1) {
            throw new PluginConfigurationException(
                    "treeType '" + pin + "' is reported by more than one loaded compiler — token names are unique across loaded compilers");
        }
    }

    /**
     * Constructs the shell for the family, raw type, encoding and schema. The family tokens {@code confluent}
     * and {@code header} are the only ones produced by {@link #framingToken(String)}.
     * @return the shell (never null)
     * @throws io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException for a raw type
     *         or encoding with no shell — fail closed, naming it
     */
    static PayloadCodec<?> shell(String family, String rawType, String encoding, long schemaId,
                                 @edu.umd.cs.findbugs.annotations.Nullable String headerName, int idBytes,
                                 @edu.umd.cs.findbugs.annotations.Nullable Schema schemaOrNull) {
        boolean json = "json".equals(encoding) || "strict".equals(encoding);
        boolean header = HEADER.equals(family);
        switch (rawType.trim().toUpperCase(Locale.ROOT)) {
            case RAW_AVRO:
                if (schemaOrNull == null) {
                    throw new IllegalStateException("an AVRO shell needs its schema");
                }
                if (header) {
                    return json
                            ? new HeaderAvroJsonCodec(schemaId, schemaOrNull, headerName, idBytes)
                            : new HeaderAvroGenericCodec(schemaId, schemaOrNull, headerName, idBytes);
                }
                return json
                        ? new ConfluentAvroJsonCodec(schemaId, schemaOrNull)
                        : new ConfluentAvroGenericCodec(schemaId, schemaOrNull);
            case RAW_JSON:
                if (header) {
                    return new HeaderJsonCodec(schemaId, headerName, idBytes);
                }
                return new ConfluentJsonCodec(schemaId);
            default:
                throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                        "no framing shell for raw schema type '" + rawType + "'");
        }
    }

    /** The supported encoding tokens per raw type, for messages and record-time checks. */
    static boolean encodingSupported(String rawType, String encoding) {
        String raw = rawType.trim().toUpperCase(Locale.ROOT);
        return switch (raw) {
            case RAW_AVRO -> "binary".equals(encoding) || "json".equals(encoding);
            case RAW_JSON -> "strict".equals(encoding);
            default -> false;
        };
    }

    /** The default encoding for a raw type when the caller does not name one. */
    static String defaultEncoding(String rawType) {
        return RAW_AVRO.equals(rawType.trim().toUpperCase(Locale.ROOT)) ? "binary" : "strict";
    }

    /** Slices the framing prefix off the member bytes (a fresh buffer sharing content with the source). */
    static java.nio.ByteBuffer unframed(java.nio.ByteBuffer member, int prefix) {
        if (prefix == 0) {
            return member.slice();
        }
        java.nio.ByteBuffer dup = member.duplicate();
        dup.position(prefix);
        return dup.slice();
    }

    /** The first occurrence of the header wins (duplicates are left on the wire, rewritten at the boundary). */
    static @edu.umd.cs.findbugs.annotations.Nullable HeaderView firstOccurrence(List<HeaderView> headers, String name) {
        for (HeaderView header : headers) {
            if (header.name().equals(name)) {
                return header;
            }
        }
        return null;
    }

    /** One key per (family, raw type, encoding, schema id): the shell class is a function of the key. */
    record ShellKey(String family, String rawType, String encoding, long id) {}

    /** A bounded access-order LRU of per-(family, raw type, encoding, id) shells; creation is a cheap wrapper, the cache exists to keep tag allocation flat. */
    static final class ShellLru extends java.util.LinkedHashMap<ShellKey, PayloadCodec<?>> {

        private static final long serialVersionUID = 1L;

        /** Bound on cached shells. */
        static final int MAX_ENTRIES = 256;

        ShellLru() {
            super(64, 0.75f, true);
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<ShellKey, PayloadCodec<?>> eldest) {
            return size() > MAX_ENTRIES;
        }
    }

    /**
     * Builds or reuses the shell for the given (family, raw type, encoding, id). The cache is per call site;
     * construction is a cheap wrapper, but the cache exists to keep tag allocation flat on the record path.
     */
    static PayloadCodec<?> shellCached(ShellLru cache, String family, String rawType, String encoding,
                                       long schemaId, String headerName, int idBytes,
                                       @edu.umd.cs.findbugs.annotations.Nullable Schema schemaOrNull) {
        ShellKey key = new ShellKey(family, rawType, encoding, schemaId);
        synchronized (cache) {
            PayloadCodec<?> cached = cache.get(key);
            if (cached != null) {
                return cached;
            }
            PayloadCodec<?> built = shell(family, rawType, encoding, schemaId, headerName, idBytes, schemaOrNull);
            cache.put(key, built);
            return built;
        }
    }
}
