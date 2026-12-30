/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.OnErrorConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The OnError decorator: configuration validation, and which failures are absorbed with which substitutions.
 * The decorator is a {@code recover}-override absorber: {@code transform} keeps the record; while a failure is
 * standing, {@code recover} returns the configured substitution (or fails the stage, leaving the failure
 * standing, when the failure's kind is not absorbed).
 */
class OnErrorTest {

    private static final BatchView BATCH = new BatchView() {
        @Override
        public long baseOffset() {
            return 0;
        }

        @Override
        public long lastOffset() {
            return 0;
        }

        @Override
        public byte magic() {
            return 2;
        }

        @Override
        public long maxTimestamp() {
            return 0;
        }

        @Override
        public TimestampType timestampType() {
            return TimestampType.CREATE_TIME;
        }

        @Override
        public CompressionType compression() {
            return CompressionType.NONE;
        }

        @Override
        public long producerId() {
            return -1;
        }

        @Override
        public short producerEpoch() {
            return -1;
        }

        @Override
        public int baseSequence() {
            return -1;
        }

        @Override
        public int partitionLeaderEpoch() {
            return -1;
        }

        @Override
        public boolean isTransactional() {
            return false;
        }

        @Override
        public int batchOrdinal() {
            return 0;
        }

        @Override
        public boolean isControlBatch() {
            return false;
        }

        @Override
        public int numRecords() {
            return 1;
        }

        @Override
        public Iterable<RecordView> records() {
            return List.of(RECORD);
        }
    };

    private static final RecordView RECORD = new RecordView() {
        @Override
        public long offset() {
            return 1L;
        }

        @Override
        public long timestamp() {
            return 42L;
        }

        @Override
        public int sequence() {
            return -1;
        }

        @Override
        public boolean hasKey() {
            return true;
        }

        @Override
        public ByteBuffer key() {
            return ByteBuffer.wrap("k".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
        }

        @Override
        public boolean hasValue() {
            return true;
        }

        @Override
        public ByteBuffer value() {
            return ByteBuffer.wrap("v".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
        }

        @Override
        public List<HeaderView> headers() {
            return List.of(new HeaderView("h", ByteBuffer.wrap("x".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer()));
        }

        @Override
        public int sizeInBytes() {
            return 16;
        }
    };

    private static StepInput input() {
        return input(RecordEdit.keep());
    }

    private static StepInput input(RecordEdit accumulated) {
        return new StepInput() {
            @Override
            public String topic() {
                return "test-topic";
            }

            @Override
            public int partition() {
                return 0;
            }

            @Override
            public Subject subject() {
                return Subject.anonymous();
            }

            @Override
            public BatchView batch() {
                return BATCH;
            }

            @Override
            public long offset() {
                return RECORD.offset();
            }

            @Override
            public long timestamp() {
                return RECORD.timestamp();
            }

            @Override
            public int sequence() {
                return RECORD.sequence();
            }

            @Override
            public int sizeInBytes() {
                return RECORD.sizeInBytes();
            }

            @Override
            public ResolvedRecord resolved() {
                return accumulated.resolve(RECORD);
            }
        };
    }

    private static StepFailure permanent() {
        return new StepFailure(new PermanentTransformException("boom"), 3, "failing-step");
    }

    private static StepFailure temporary() {
        return new StepFailure(new TemporaryTransformException("registry down"), 3, "failing-step");
    }

    /**
     * The shape of the failure `ApplyTo` produces for a nested payload-scope failure under {@code on: permanent}:
     * the bridge preserves the temporary case, wrapping the nested failure for attribution (plugin and member
     * named, the original as cause).
     */
    private static StepFailure nestedTemporaryPayloadFailure() {
        return new StepFailure(new TemporaryTransformException(
                "payload-scope plugin 'TempFailingPayload' failed for record member 'value': registry down"),
                2, "ApplyTo");
    }

    private static RecordTransform configure(String on, OnErrorConfig.Substitute substitute) {
        return new OnError().configure(new OnErrorConfig(on, substitute), null);
    }

    private static StepOutcome join(CompletionStage<StepOutcome> stage) {
        return stage.toCompletableFuture().join();
    }

    // --- configuration ---

    @Test
    void defaultsToPermanentWhenOnIsAbsent() {
        RecordTransform transform = configure(null, new OnErrorConfig.Substitute(null, true, null));

        StepOutcome absorbed = join(transform.recover(permanent(), input()));

        assertThat(absorbed).isInstanceOf(StepEdit.class);
    }

    @Test
    void parsesOnCaseInsensitively() {
        assertThat(join(configure("PERMANENT", new OnErrorConfig.Substitute(true, null, null)).recover(permanent(), input())))
                .isInstanceOf(StepEdit.class);
        assertThat(join(configure("Any", new OnErrorConfig.Substitute(true, null, null)).recover(temporary(), input())))
                .isInstanceOf(StepEdit.class);
    }

    @Test
    void rejectsUnknownOn() {
        assertThatThrownBy(() -> configure("explode", new OnErrorConfig.Substitute(true, null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("on must be 'permanent' or 'any'");
    }

    @Test
    void rejectsMissingSubstitute() {
        assertThatThrownBy(() -> configure("permanent", null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("substitute must be configured");
    }

    @Test
    void rejectsSubstituteWithNoClearSet() {
        assertThatThrownBy(() -> configure("permanent", new OnErrorConfig.Substitute(false, false, false)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one of clearKey, clearValue, clearHeaders");
        assertThatThrownBy(() -> configure("permanent", new OnErrorConfig.Substitute(null, null, null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("at least one of clearKey, clearValue, clearHeaders");
    }

    // --- absorption semantics ---

    @Test
    void transformKeepsTheRecordWhenNoFailureIsStanding() {
        StepOutcome out = join(configure(null, new OnErrorConfig.Substitute(true, true, true)).transform(input()));

        assertThat(out).isInstanceOf(StepEdit.class);
        assertThat(((StepEdit) out).edit().isKeep()).isTrue();
    }

    @Test
    void permanentFailureAbsorbedByDefault() {
        StepOutcome out = join(configure(null, new OnErrorConfig.Substitute(null, true, null)).recover(permanent(), input()));

        assertThat(out).isInstanceOf(StepEdit.class);
        ResolvedRecord resolved = ((StepEdit) out).edit().resolve(RECORD);
        assertThat(resolved.value()).isNull();
        assertThat(resolved.key()).isNotNull();
        assertThat(resolved.headers()).hasSize(1);
    }

    @Test
    void temporaryFailureStandsWhenOnIsPermanent() {
        StepFailure failure = temporary();

        CompletionStage<StepOutcome> out = configure("permanent", new OnErrorConfig.Substitute(null, true, null))
                .recover(failure, input());

        assertThatThrownBy(out.toCompletableFuture()::join)
                .isInstanceOf(java.util.concurrent.CompletionException.class)
                .satisfies(e -> assertThat(e.getCause()).isSameAs(failure.cause()));
    }

    @Test
    void nestedPayloadTemporaryFailureIsNotAbsorbedByPermanent() {
        StepFailure failure = nestedTemporaryPayloadFailure();

        CompletionStage<StepOutcome> out = configure("permanent", new OnErrorConfig.Substitute(null, true, null))
                .recover(failure, input());

        assertThatThrownBy(out.toCompletableFuture()::join)
                .hasCauseInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void nestedPayloadTemporaryFailureAbsorbedWhenOnIsAny() {
        StepOutcome out = join(configure("any", new OnErrorConfig.Substitute(null, true, null))
                .recover(nestedTemporaryPayloadFailure(), input()));

        assertThat(out).isInstanceOf(StepEdit.class);
    }

    @Test
    void temporaryFailureAbsorbedWhenOnIsAny() {
        StepOutcome out = join(configure("any", new OnErrorConfig.Substitute(null, true, null)).recover(temporary(), input()));

        assertThat(out).isInstanceOf(StepEdit.class);
    }

    @Test
    void clearKeyClearsOnlyTheKey() {
        StepOutcome out = join(configure(null, new OnErrorConfig.Substitute(true, null, null)).recover(permanent(), input()));

        ResolvedRecord resolved = ((StepEdit) out).edit().resolve(RECORD);
        assertThat(resolved.key()).isNull();
        assertThat(resolved.value()).isNotNull();
        assertThat(resolved.headers()).hasSize(1);
    }

    @Test
    void clearHeadersClearsOnlyTheHeaders() {
        StepOutcome out = join(configure(null, new OnErrorConfig.Substitute(null, null, true)).recover(permanent(), input()));

        ResolvedRecord resolved = ((StepEdit) out).edit().resolve(RECORD);
        assertThat(resolved.key()).isNotNull();
        assertThat(resolved.value()).isNotNull();
        assertThat(resolved.headers()).isEmpty();
    }

    @Test
    void multipleClearsCompose() {
        StepOutcome out = join(configure(null, new OnErrorConfig.Substitute(true, true, true)).recover(permanent(), input()));

        ResolvedRecord resolved = ((StepEdit) out).edit().resolve(RECORD);
        assertThat(resolved.key()).isNull();
        assertThat(resolved.value()).isNull();
        assertThat(resolved.headers()).isEmpty();
    }
}
