/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Test fixture compiler that counts {@code initialize}/{@code create} calls and can be configured to fail
 * either phase — used to pin the wiring contract: exactly once, before work, the created instance used for
 * work. {@link #create} returns a {@link WiredRecordingFixtureCompiler} rather than {@code this}, so the
 * resolved (wired) instance is distinguishable from the enumerated singleton in the startup log.
 */
class RecordingFixtureCompiler implements SchemaCompiler {

    final AtomicInteger initializeCalls = new AtomicInteger();
    final AtomicInteger createCalls = new AtomicInteger();
    /** The tokens passed to {@link #create}, in order — equality across scopes is the value-equal-token contract. */
    final java.util.List<CompilerInitialization> createTokens = new java.util.concurrent.CopyOnWriteArrayList<>();

    private final String rawSchemaType;
    private final TreeType treeType;
    @Nullable
    private final String initializeFailure;
    @Nullable
    private final String createFailure;
    private final boolean initializeReturnsNullToken;

    RecordingFixtureCompiler(String rawSchemaType, TreeType treeType) {
        this(rawSchemaType, treeType, null, null, false);
    }

    RecordingFixtureCompiler(String rawSchemaType, TreeType treeType, @Nullable String initializeFailure,
                             @Nullable String createFailure, boolean initializeReturnsNullToken) {
        this.rawSchemaType = Objects.requireNonNull(rawSchemaType);
        this.treeType = Objects.requireNonNull(treeType);
        this.initializeFailure = initializeFailure;
        this.createFailure = createFailure;
        this.initializeReturnsNullToken = initializeReturnsNullToken;
    }

    @Override
    public String rawSchemaType() {
        return rawSchemaType;
    }

    @Override
    public TreeType treeType() {
        return treeType;
    }

    @Override
    public Set<String> formatLimitKeys() {
        return Set.of();
    }

    @Override
    public Object compile(SchemaId key, String schemaText) {
        return "artifact:" + rawSchemaType + ":" + treeType.name();
    }

    @Override
    public CompilerInitialization initialize(Object boundConfig) {
        initializeCalls.incrementAndGet();
        if (initializeReturnsNullToken) {
            // the SPI says never null — the factory must defend, not crash
            return null;
        }
        if (initializeFailure != null) {
            throw new IllegalArgumentException(initializeFailure);
        }
        return new RecordingInitialization(boundConfig);
    }

    @Override
    public SchemaCompiler create(CompilerInitialization initialization) {
        createCalls.incrementAndGet();
        createTokens.add(initialization);
        if (!(initialization instanceof RecordingInitialization)) {
            throw new IllegalArgumentException("foreign wiring token: " + initialization);
        }
        if (createFailure != null) {
            throw new IllegalArgumentException(createFailure);
        }
        return new WiredRecordingFixtureCompiler(rawSchemaType, treeType);
    }

    /** Value-equal wiring token carrying the bound configuration — equality across scopes for the same wiring. */
    record RecordingInitialization(@Nullable Object boundConfig) implements CompilerInitialization {}
}
