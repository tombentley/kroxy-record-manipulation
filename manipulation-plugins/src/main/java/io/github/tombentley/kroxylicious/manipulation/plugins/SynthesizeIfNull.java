/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

/**
 * A presence gate: synthesizes a configured value for the absent member, and passes every other member through
 * unchanged. The {@code Null}→{@code Present} spelling of the presence gates — for test data generation, for
 * backfilling a header that is only sometimes present, for giving a downstream validator a value to chew on:
 *
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: SynthesizeIfNull    # an absent value becomes the literal 'backfill'
 *             config: { value: backfill }
 *           - plugin: JsonRemoveProperties
 *             config: { remove: ["$.card.cvv"] }
 * }</pre>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>A {@link Payload.Null} member is replaced by a {@link Payload.Present} carrying the configured bytes;
 *       downstream steps in the same pipeline see ordinary bytes, not a hole.</li>
 *   <li>Any other member — {@link Payload.Present} and {@link Payload.Empty} alike — is carried through
 *       reference-identical. This gate never fires on a member that exists.</li>
 *   <li>{@code value} is required and must decode to at least one byte (a zero-byte synthesis is rejected at
 *       startup — leave the absent member absent by omitting the step instead). {@code encoding} selects how
 *       {@code value} is decoded: {@code utf8} (the default) takes {@code value} as the literal string,
 *       {@code base64} decodes the standard base64 alphabet (padding required), and {@code hex} decodes pairs of
 *       hex digits, case-insensitive. Leading and trailing whitespace is ignored for {@code base64} and
 *       {@code hex}; {@code utf8} is taken verbatim. An unknown encoding, malformed {@code base64} or {@code hex}
 *       input, or a zero-byte decode fails startup.</li>
 * </ul>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = SynthesizeIfNull.Config.class)
public final class SynthesizeIfNull implements PayloadTransformService<SynthesizeIfNull.Config> {

    /**
     * Configuration for the plugin.
     * @param value the bytes to synthesize, decoded with {@code encoding} (required, at least one byte after decoding)
     * @param encoding how {@code value} is decoded: {@code utf8} (the default), {@code base64} or {@code hex};
     *                 case-insensitive, and {@code -}/{@code _} are ignored ({@code UTF-8} binds as {@code utf8})
     */
    public record Config(@JsonProperty(value = "value", required = true) String value,
                         @JsonProperty("encoding") String encoding) {}

    /**
     * Creates the plugin.
     */
    public SynthesizeIfNull() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        if (config == null) {
            throw new PluginConfigurationException(
                    "value must be configured, e.g. value: 'not-available' (encoding defaults to utf8)");
        }
        Objects.requireNonNull(context, "context must not be null");
        if (config.value() == null) {
            throw new PluginConfigurationException(
                    "value must be configured, e.g. value: 'not-available' (encoding defaults to utf8)");
        }
        String encoding = normalizeEncoding(config.encoding());
        byte[] bytes = decode(config.value(), encoding);
        if (bytes.length == 0) {
            throw new PluginConfigurationException("value decodes to zero bytes with encoding '" + encoding
                    + "'; SynthesizeIfNull requires at least one byte — omit the step to leave absent members absent");
        }
        return new SynthesizeIfNullTransform(bytes);
    }

    private static String normalizeEncoding(String encoding) {
        if (encoding == null) {
            return "utf8";
        }
        String normalized = encoding.trim().toLowerCase(Locale.ROOT).replace("-", "").replace("_", "");
        switch (normalized) {
            case "utf8":
            case "base64":
            case "hex":
                return normalized;
            default:
                throw new PluginConfigurationException(
                        "encoding must be 'utf8', 'base64' or 'hex' but was '" + encoding + "'");
        }
    }

    private static byte[] decode(String value, String encoding) {
        switch (encoding) {
            case "utf8":
                return value.getBytes(StandardCharsets.UTF_8);
            case "base64":
                try {
                    return Base64.getDecoder().decode(value.trim());
                }
                catch (IllegalArgumentException e) {
                    throw new PluginConfigurationException(
                            "value is not valid base64 (standard alphabet, padding required): " + e.getMessage(), e);
                }
            case "hex":
                return decodeHex(value.trim());
            default:
                throw new IllegalStateException("unreachable: encoding '" + encoding + "' was validated");
        }
    }

    private static byte[] decodeHex(String value) {
        if (value.length() % 2 != 0) {
            throw new PluginConfigurationException(
                    "value has an odd number of hex digits (" + value.length() + "); hex encodes two digits per byte");
        }
        byte[] out = new byte[value.length() / 2];
        for (int i = 0; i < out.length; i++) {
            int hi = Character.digit(value.charAt(2 * i), 16);
            int lo = Character.digit(value.charAt(2 * i + 1), 16);
            if (hi < 0 || lo < 0) {
                throw new PluginConfigurationException(
                        "value is not valid hex at position " + (hi < 0 ? 2 * i : 2 * i + 1)
                                + "; hex encodes pairs of digits 0-9, a-f, A-F");
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    private static final class SynthesizeIfNullTransform implements PayloadTransform {

        private final byte[] bytes;

        private SynthesizeIfNullTransform(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public CompletableFuture<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // the configured bytes are never mutated and never exposed mutably; sharing the array is fine
                return CompletableFuture.completedFuture(Result.value(Payload.ofBytes(ByteBuffer.wrap(bytes))));
            }
            return CompletableFuture.completedFuture(Result.value(member));
        }
    }
}
