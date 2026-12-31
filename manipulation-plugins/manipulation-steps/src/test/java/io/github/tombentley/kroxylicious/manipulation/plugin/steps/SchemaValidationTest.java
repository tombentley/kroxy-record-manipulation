/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.Map;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.steps.TestSupport.FixtureValidatingParser;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.TestSupport.NamedTreeType;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.SchemaValidationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType;

class SchemaValidationTest {

    private static PayloadTransform configure() {
        return configure(new SchemaValidationConfig(null));
    }

    private static PayloadTransform configure(SchemaValidationConfig config) {
        // the step never resolves services or plugins at configure time — assert that by forbidding both
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new AssertionError("SchemaValidation must not obtain plugins at configure time");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new AssertionError("SchemaValidation must not obtain services at configure time");
            }
        };
        return new SchemaValidation().configure(config, context);
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof java.util.concurrent.CompletionException || t instanceof java.util.concurrent.ExecutionException)
                && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Result<Payload> outcome(PayloadTransform transform, Payload member) throws Exception {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
    }

    private static Throwable failure(PayloadTransform transform, Payload member) {
        try {
            Result<Payload> result = outcome(transform, member);
            Assertions.fail("expected the transform to fail, but it completed with " + result);
            throw new IllegalStateException();
        }
        catch (Exception e) {
            return unwrap(e);
        }
    }

    @Test
    void aConformingTreePassesAndIsReturnedReferenceIdentical() throws Exception {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Result<Payload> result = outcome(configure(), member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
        Assertions.assertThat(artifact.validateCalls()).isEqualTo(1);
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() throws Exception {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Result<Payload> result = outcome(configure((SchemaValidationConfig) null), member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void aNonConformingTreeFailsWithSchemaConformanceException() {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember(TestSupport.FAILING_TREE,
                TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class)
                .isNotInstanceOf(RegistryContentException.class);
        Assertions.assertThat(((SchemaConformanceException) failure).problems())
                .singleElement()
                .satisfies(problem -> {
                    Assertions.assertThat(problem.code()).isEqualTo("fixture");
                    Assertions.assertThat(problem.locator()).isEqualTo("/");
                });
    }

    @Test
    void theCarriedEntryIsAuthoritativeAnUnknownIdIsNeverFetched() throws Exception {
        // an entry for an id no registry would ever serve — the carried entry is the whole input; there is
        // no fetch to fail
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(987654), artifact));

        Result<Payload> result = outcome(configure(), member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void anEntryWithAFetchTimeCompileFailureFailsPermanentlyNamingTheFlavor() {
        TreeType flavor = TreeType.AvroGeneric.INSTANCE;
        SchemaEntry entry = TestSupport.entry(TestSupport.id(1), "AVRO", Map.of(),
                Map.of(flavor, new RegistryContentException("synthetic compile failure")));
        Payload member = TestSupport.treeMember("a-tree", entry);

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(RegistryContentException.class);
        Assertions.assertThat(failure.getMessage()).contains("avro-generic");
    }

    @Test
    void anArtifactThatCannotCheckTreesFailsPermanentlyNamingTheFlavor() {
        SchemaEntry entry = TestSupport.avroEntry(TestSupport.id(1), new TestSupport.FixtureParseOnlyParser());
        Payload member = TestSupport.treeMember("a-tree", entry);

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(RegistryContentException.class);
        Assertions.assertThat(failure.getMessage()).contains("avro-generic");
    }

    @Test
    void anArtifactReturningClearMapsToAPermanentFailureNeverToClear() {
        FixtureValidatingParser artifact = new FixtureValidatingParser(TestSupport.Misbehaviour.RETURNS_CLEAR);
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("never produces");
    }

    @Test
    void anArtifactThrowingARuntimeExceptionMapsToAPermanentStaticFailure() {
        FixtureValidatingParser artifact = new FixtureValidatingParser(TestSupport.Misbehaviour.THROWS_RUNTIME);
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class)
                .isNotInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(failure.getMessage()).contains("artifact threw");
    }

    @Test
    void anArtifactThrowingAStackOverflowMapsToAPermanentStaticFailure() {
        FixtureValidatingParser artifact = new FixtureValidatingParser(TestSupport.Misbehaviour.THROWS_STACK_OVERFLOW);
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("artifact threw");
    }

    @Test
    void aNullMemberIsReturnedReferenceIdentical() throws Exception {
        Result<Payload> result = outcome(configure(), Payload.Null.INSTANCE);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsWithSchemaConformanceException() {
        Throwable failure = failure(configure(), Payload.Empty.INSTANCE);

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(((SchemaConformanceException) failure).problems())
                .singleElement()
                .satisfies(problem -> Assertions.assertThat(problem.code()).isEqualTo("empty"));
    }

    @Test
    void aMemberThatWasNotResolvedFailsPermanentlyNamingTheMissingStep() {
        Throwable failure = failure(configure(), TestSupport.bytesMember());

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class)
                .isNotInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(failure.getMessage()).contains("resolving step").contains("SchemaResolution");
    }

    @Test
    void aResolvedButUnreadMemberFailsPermanentlyNamingTheMissingStep() {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.schemaTaggedMember(TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("read step");
        Assertions.assertThat(artifact.validateCalls()).isZero();
    }

    @Test
    void aMemberWithNoResolvedSchemaFailsPermanentlyNamingTheMissingResolutionStep() {
        Payload member = TestSupport.idOnlyTreeMember("a-tree", TestSupport.id(1));

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("resolved schema");
    }

    @Test
    void aNonSchemaEntryResolvedSchemaFailsPermanentlyNamingItsType() {
        Payload member = Payload.Tree.of(new TestSupport.FixtureCodec(), "a-tree",
                null, TestSupport.id(1), "AVRO", "not-a-schema-entry");

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("String");
    }

    @Test
    void anIncoherentIdentityFailsPermanentlyNamingThePair() {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        SchemaEntry entry = TestSupport.avroEntry(TestSupport.id(1), artifact);

        Throwable failure = failure(configure(), TestSupport.incoherentIdMember("a-tree", entry));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("incoherent");
    }

    @Test
    void anIncoherentRawTypeFailsPermanentlyNamingThePair() {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        SchemaEntry entry = TestSupport.avroEntry(TestSupport.id(1), artifact);

        Throwable failure = failure(configure(), TestSupport.incoherentRawTypeMember("a-tree", entry));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("incoherent");
    }

    @Test
    void anUnpinnedEntryWithOneFlavorResolvesToIt() throws Exception {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Result<Payload> result = outcome(configure(), member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void anUnpinnedEntryWithTwoFlavorsFailsPermanentlyNamingTheCandidates() {
        NamedTreeType first = new NamedTreeType("fixture-a");
        NamedTreeType second = new NamedTreeType("fixture-b");
        SchemaEntry entry = TestSupport.entry(TestSupport.id(1), "AVRO",
                Map.of(first, new FixtureValidatingParser(), second, new FixtureValidatingParser()), Map.of());
        Payload member = TestSupport.treeMember("a-tree", entry);

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("fixture-a").contains("fixture-b").contains("treeType");
    }

    @Test
    void anUnpinnedEntryWithNoFlavorsFailsPermanentlyNamingTheRawType() {
        SchemaEntry entry = TestSupport.entry(TestSupport.id(1), "AVRO", Map.of(), Map.of());
        Payload member = TestSupport.treeMember("a-tree", entry);

        Throwable failure = failure(configure(), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("AVRO");
    }

    @Test
    void aPinnedFlavorIsSelectedCaseInsensitively() throws Exception {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Result<Payload> result = outcome(configure(new SchemaValidationConfig("AVRO-Generic")), member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(artifact.validateCalls()).isEqualTo(1);
    }

    @Test
    void aPinnedFlavorTheEntryCarriesNoOutcomeForFailsPermanentlyNamingTheCandidates() {
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Throwable failure = failure(configure(new SchemaValidationConfig("jackson2")), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("jackson2").contains("avro-generic");
    }

    @Test
    void aPinnedTokenMatchingTwoFlavorsFailsPermanentlyNamingTheAmbiguity() {
        // same token reported by two flavors (token uniqueness is enforced across loaded compilers at fetch
        // time, not here) — fail closed naming them rather than pick by iteration order
        NamedTreeType first = new NamedTreeType("Fixture-Token");
        NamedTreeType second = new NamedTreeType("FIXTURE-token");
        SchemaEntry entry = TestSupport.entry(TestSupport.id(1), "AVRO",
                Map.of(first, new FixtureValidatingParser(), second, new FixtureValidatingParser()), Map.of());
        Payload member = TestSupport.treeMember("a-tree", entry);

        Throwable failure = failure(configure(new SchemaValidationConfig("fixture-token")), member);

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("fixture-token");
    }

    @Test
    void theStepPerformsNoRegistryCallsAndNoParses() throws Exception {
        // a counting parser stands in for "one parse across the chain": zero parse calls happen here, and
        // the member passes without any service client
        FixtureValidatingParser artifact = new FixtureValidatingParser();
        Payload member = TestSupport.treeMember("a-tree", TestSupport.avroEntry(TestSupport.id(1), artifact));

        Result<Payload> result = outcome(configure(), member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(artifact.validateCalls()).isEqualTo(1);
    }

    @Test
    void blankTreeTypeFailsAtBindingTime() {
        Assertions.assertThatThrownBy(() -> new SchemaValidationConfig("   "))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType");
    }

    @Test
    void treeTypeIsNormalisedToLowerCase() {
        Assertions.assertThat(new SchemaValidationConfig("  AVRO-Generic  ").treeType())
                .isEqualTo("avro-generic");
    }
}
