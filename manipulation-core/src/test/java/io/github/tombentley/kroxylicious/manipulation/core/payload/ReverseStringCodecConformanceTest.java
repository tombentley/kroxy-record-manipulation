/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.charset.StandardCharsets;

/**
 * The kit applied to the toy {@link ReverseStringCodec}, proving the conformance contract is satisfiable and
 * the kit itself works. Real format modules extend the kit the same way.
 */
class ReverseStringCodecConformanceTest extends PayloadCodecConformanceTest<String> {

    // "hello kafka" reversed on the wire
    private static final byte[] GOLDEN = "akfak olleh".getBytes(StandardCharsets.UTF_8);

    @Override
    protected PayloadCodec<String> codec() {
        return ReverseStringCodec.jsonLike();
    }

    @Override
    protected String sampleTree() {
        return "hello kafka";
    }

    @Override
    protected byte[] goldenWire() {
        return GOLDEN.clone();
    }

    @Override
    protected byte[] invalidWire() {
        return new byte[]{ 'a', 0, 'b' };
    }
}
