/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SynthesizeIfNullConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code SynthesizeIfNull} presence gate: the bytes it synthesizes, its encodings, and the pass-through
 * cases.
 */
class SynthesizeIfNullTest {

    private static PayloadTransform configure(SynthesizeIfNullConfig config) {
        return new SynthesizeIfNull().configure(config, new NoOpInitializationContext());
    }

    private static PayloadTransform configured(String yaml) throws IOException {
        JsonNode tree = ConfigParser.createObjectMapper().readTree(yaml);
        SynthesizeIfNullConfig config = ConfigParser.createObjectMapper().treeToValue(tree,
                SynthesizeIfNullConfig.class);
        return configure(config);
    }

    private static Payload present(String content) {
        return Payload.ofBytes(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static Result<Payload> apply(PayloadTransform gate, Payload member) {
        return gate.apply(member, PayloadContext.simple()).toCompletableFuture().join();
    }

    private static byte[] bytesOf(Payload payload) {
        ByteBuffer bytes = payload.bytes();
        byte[] out = new byte[bytes.remaining()];
        bytes.get(out);
        return out;
    }

    private static Payload synthesized(PayloadTransform gate) {
        return ((Result.Value<Payload>) apply(gate, Payload.Null.INSTANCE)).root();
    }

    @Test
    void anAbsentMemberIsReplacedByTheConfiguredUtf8Bytes() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("backfill", null));

        Payload synthesized = synthesized(gate);

        assertThat(synthesized).isInstanceOf(Payload.Bytes.class);
        assertThat(new String(bytesOf(synthesized), StandardCharsets.UTF_8)).isEqualTo("backfill");
    }

    @Test
    void utf8IsTakenVerbatimNotTrimmed() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("  padded  ", "utf8"));

        assertThat(new String(bytesOf(synthesized(gate)), StandardCharsets.UTF_8)).isEqualTo("  padded  ");
    }

    @Test
    void utf8SynthesisEncodesNonAsciiAsUtf8() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("héllo", "utf8"));

        assertThat(bytesOf(synthesized(gate)))
                .isEqualTo("héllo".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void base64DecodesToTheConfiguredBytes() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("aGVsbG8=", "base64"));

        assertThat(bytesOf(synthesized(gate))).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void base64EncodingIsCaseInsensitiveAndIgnoresSurroundingWhitespace() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("  aGVsbG8=\n", "Base64"));

        assertThat(bytesOf(synthesized(gate))).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void base64WithTheUrlSafeAlphabetIsRejectedAtStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("aGVsbG8-", "base64")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("base64");
    }

    @Test
    void base64WithAnOutOfAlphabetCharacterIsRejectedAtStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("aGVsbG8!", "base64")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("base64");
    }

    @Test
    void hexDecodesPairsOfDigitsCaseInsensitively() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("00ff7F4a", "hex"));

        assertThat(bytesOf(synthesized(gate))).isEqualTo(new byte[]{ 0x00, (byte) 0xff, 0x7f, 0x4a });
    }

    @Test
    void hexWithAnOddNumberOfDigitsFailsStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("0ff", "hex")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("odd");
    }

    @Test
    void hexWithABadDigitFailsStartupNamingThePosition() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("00zz", "hex")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("2");
    }

    @Test
    void hexSurroundingWhitespaceIsIgnored() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("  00ff\n", "hex"));

        assertThat(bytesOf(synthesized(gate))).isEqualTo(new byte[]{ 0x00, (byte) 0xff });
    }

    @Test
    void anUnknownEncodingFailsStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("aGVsbG8=", "rot13")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("rot13")
                .hasMessageContaining("utf8");
    }

    @Test
    void theUtf8SpellingWithHyphenOrUnderscoreBindsAsUtf8() {
        for (String encoding : new String[]{ "UTF-8", "utf_8", "Utf8" }) {
            PayloadTransform gate = configure(new SynthesizeIfNullConfig("x", encoding));
            assertThat(bytesOf(synthesized(gate))).isEqualTo("x".getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void aMissingValueFailsStartupWithALegibleMessage() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig(null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("value");
    }

    @Test
    void aMissingConfigurationFailsStartupWithALegibleMessage() {
        assertThatThrownBy(() -> configure(null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("value");
    }

    @Test
    void aZeroByteUtf8ValueIsRejectedAtStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("", "utf8")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("zero bytes");
    }

    @Test
    void aZeroByteBase64ValueIsRejectedAtStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("", "base64")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("zero bytes");
    }

    @Test
    void aZeroByteHexValueIsRejectedAtStartup() {
        assertThatThrownBy(() -> configure(new SynthesizeIfNullConfig("", "hex")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("zero bytes");
    }

    @Test
    void aPresentMemberPassesThroughReferenceIdentical() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("backfill", null));
        Payload member = present("existing");

        assertThat(((Result.Value<Payload>) apply(gate, member)).root()).isSameAs(member);
    }

    @Test
    void anEmptyMemberPassesThroughReferenceIdentical() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("backfill", null));

        assertThat(((Result.Value<Payload>) apply(gate, Payload.Empty.INSTANCE)).root())
                .isSameAs(Payload.Empty.INSTANCE);
    }

    @Test
    void eachSynthesisYieldsAFreshPayloadCarryingTheConfiguredBytes() {
        PayloadTransform gate = configure(new SynthesizeIfNullConfig("backfill", null));

        Payload first = synthesized(gate);
        Payload second = synthesized(gate);

        assertThat(bytesOf(first)).isEqualTo(bytesOf(second));
    }

    @Test
    void yamlBindingOfAValidConfigSynthesizesTheConfiguredBytes() throws IOException {
        PayloadTransform gate = configured("{ value: aGVsbG8=, encoding: base64 }");

        assertThat(bytesOf(synthesized(gate))).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
    }

    /** A context-free initialization context; the gates resolve no services. */
    private static final class NoOpInitializationContext implements PayloadInitializationContext {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new IllegalStateException("the gates resolve no services");
        }

        @Override
        public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
            throw new IllegalStateException("the gates need no service clients");
        }
    }
}
