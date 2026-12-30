/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Matrix tests for {@link RecordEdit#andThen(RecordEdit)}: scalar last-writer-wins, header patches concatenate
 * in call order, a later wholesale replacement supersedes earlier header state, and drops are sticky. The
 * assertions go through {@link RecordEdit#resolve(RecordView)} so the composed edit is checked by its effect,
 * not by its representation.
 */
class RecordEditAndThenTest {

    private static final long TIMESTAMP = 1000L;

    // --- identity / empty cases ---

    @Test
    void keepThenKeepIsKeep() {
        RecordEdit composed = RecordEdit.keep().andThen(RecordEdit.keep());
        assertThat(composed.isKeep()).isTrue();
    }

    @Test
    void keepThenEditResolvesLikeEdit() {
        RecordEdit edit = sampleEdit();
        RecordView view = originalView();
        assertResolvedEquals(RecordEdit.keep().andThen(edit).resolve(view), edit.resolve(view));
    }

    @Test
    void editThenKeepResolvesLikeEdit() {
        RecordEdit edit = sampleEdit();
        RecordView view = originalView();
        assertResolvedEquals(edit.andThen(RecordEdit.keep()).resolve(view), edit.resolve(view));
    }

    @Test
    void composingKeepsDoesNotCollapseADrop() {
        assertThat(RecordEdit.keep().andThen(RecordEdit.drop()).isDrop()).isTrue();
        assertThat(RecordEdit.drop().andThen(RecordEdit.keep()).isDrop()).isTrue();
    }

    @Test
    void nullOperandIsRejected() {
        assertThatThrownBy(() -> RecordEdit.keep().andThen(null))
                .isInstanceOf(NullPointerException.class);
    }

    // --- scalar last-writer-wins ---

    @Test
    void laterValueEditWins() {
        RecordEdit composed = RecordEdit.value(bb("first")).andThen(RecordEdit.value(bb("second")));
        assertThat(str(composed.resolve(originalView()).value())).isEqualTo("second");
    }

    @Test
    void laterClearValueWinsOverEarlierSet() {
        RecordEdit composed = RecordEdit.value(bb("first"))
                .andThen(RecordEdit.builder().clearValue().build());
        assertThat(composed.resolve(originalView()).value()).isNull();
    }

    @Test
    void laterSetValueWinsOverEarlierClear() {
        RecordEdit composed = RecordEdit.builder().clearValue().build()
                .andThen(RecordEdit.value(bb("second")));
        assertThat(str(composed.resolve(originalView()).value())).isEqualTo("second");
    }

    @Test
    void earlierValueEditSurvivesKeep() {
        RecordEdit composed = RecordEdit.value(bb("first")).andThen(RecordEdit.keep());
        assertThat(str(composed.resolve(originalView()).value())).isEqualTo("first");
    }

    @Test
    void laterKeyEditWins() {
        RecordEdit composed = RecordEdit.builder().key(bb("first")).build()
                .andThen(RecordEdit.builder().key(bb("second")).build());
        assertThat(str(composed.resolve(originalView()).key())).isEqualTo("second");
    }

    @Test
    void laterClearKeyWinsOverEarlierSet() {
        RecordEdit composed = RecordEdit.builder().key(bb("first")).build()
                .andThen(RecordEdit.builder().clearKey().build());
        assertThat(composed.resolve(originalView()).key()).isNull();
    }

    @Test
    void laterSetKeyWinsOverEarlierClear() {
        RecordEdit composed = RecordEdit.builder().clearKey().build()
                .andThen(RecordEdit.builder().key(bb("second")).build());
        assertThat(str(composed.resolve(originalView()).key())).isEqualTo("second");
    }

    @Test
    void unrelatedScalarUntouchedByOtherScalarEdit() {
        RecordEdit composed = RecordEdit.value(bb("only-value"))
                .andThen(RecordEdit.builder().key(bb("only-key")).build());
        ResolvedRecord resolved = composed.resolve(originalView());
        assertAll(
                () -> assertThat(str(resolved.key())).isEqualTo("only-key"),
                () -> assertThat(str(resolved.value())).isEqualTo("only-value"));
    }

    // --- header composition ---

    @Test
    void headerPatchesConcatenateInCallOrder() {
        RecordEdit first = RecordEdit.builder().headers(h -> h.addLast("first", bytes("1"))).build();
        RecordEdit second = RecordEdit.builder().headers(h -> h.addLast("second", bytes("2"))).build();
        List<HeaderView> resolved = first.andThen(second).resolve(originalView()).headers();
        assertHeaderKeys(resolved, "a", "b", "a", "first", "second");
    }

    @Test
    void concatenatedPatchSeesIntermediateState() {
        // second removes what first added — proving concat is not two independent patches over the original
        RecordEdit first = RecordEdit.builder().headers(h -> h.addLast("tmp", bytes("1"))).build();
        RecordEdit second = RecordEdit.builder().headers(h -> h.removeAll("tmp")).build();
        List<HeaderView> resolved = first.andThen(second).resolve(originalView()).headers();
        assertHeaderKeys(resolved, "a", "b", "a");
    }

    @Test
    void laterReplaceAllSupersedesEarlierPatch() {
        RecordEdit first = RecordEdit.builder().headers(h -> h.addLast("ignored", bytes("1"))).build();
        RecordEdit second = RecordEdit.builder().setHeaders(List.of(header("replacement", "2"))).build();
        assertHeaderKeys(first.andThen(second).resolve(originalView()).headers(), "replacement");
    }

    @Test
    void laterPatchAppliesOverEarlierReplaceAll() {
        RecordEdit first = RecordEdit.builder().setHeaders(List.of(header("base", "1"))).build();
        RecordEdit second = RecordEdit.builder().headers(h -> h.addLast("added", bytes("2"))).build();
        assertHeaderKeys(first.andThen(second).resolve(originalView()).headers(), "base", "added");
    }

    @Test
    void laterClearHeadersSupersedesEarlierState() {
        RecordEdit first = RecordEdit.builder().headers(h -> h.addLast("ignored", bytes("1"))).build();
        RecordEdit second = RecordEdit.builder().clearHeaders().build();
        assertThat(first.andThen(second).resolve(originalView()).headers()).isEmpty();
    }

    @Test
    void patchAfterClearHeadersStartsFromEmpty() {
        RecordEdit first = RecordEdit.builder().clearHeaders().build();
        RecordEdit second = RecordEdit.builder().headers(h -> h.addLast("only", bytes("1"))).build();
        assertHeaderKeys(first.andThen(second).resolve(originalView()).headers(), "only");
    }

    @Test
    void laterReplaceAllSupersedesEarlierReplaceAll() {
        RecordEdit first = RecordEdit.builder().setHeaders(List.of(header("first", "1"))).build();
        RecordEdit second = RecordEdit.builder().setHeaders(List.of(header("second", "2"))).build();
        assertHeaderKeys(first.andThen(second).resolve(originalView()).headers(), "second");
    }

    @Test
    void replaceAllThenKeepRetainsReplacement() {
        RecordEdit first = RecordEdit.builder().setHeaders(List.of(header("base", "1"))).build();
        assertHeaderKeys(first.andThen(RecordEdit.keep()).resolve(originalView()).headers(), "base");
    }

    @Test
    void patchesUnderKeepReturnOriginalHeaders() {
        RecordEdit composed = RecordEdit.keep().andThen(RecordEdit.keep());
        List<HeaderView> resolved = composed.resolve(originalView()).headers();
        assertHeaderKeys(resolved, "a", "b", "a");
    }

    // --- timestamps ---

    @Test
    void compositionNeverChangesTheTimestamp() {
        RecordView view = originalView();
        RecordEdit composed = sampleEdit().andThen(sampleEdit2());
        assertThat(composed.resolve(view).timestamp()).isEqualTo(TIMESTAMP);
    }

    // --- drop semantics ---

    @Test
    void dropInEitherOperandDropsTheRecord() {
        assertThat(RecordEdit.keep().andThen(RecordEdit.drop()).isDrop()).isTrue();
        assertThat(RecordEdit.drop().andThen(RecordEdit.keep()).isDrop()).isTrue();
        assertThat(RecordEdit.value(bb("v")).andThen(RecordEdit.drop()).isDrop()).isTrue();
        assertThat(RecordEdit.drop().andThen(RecordEdit.value(bb("v"))).isDrop()).isTrue();
    }

    @Test
    void dropCarriesTheOtherEditsMembers() {
        RecordEdit composed = RecordEdit.drop().andThen(RecordEdit.value(bb("v")));
        assertThat(composed.isDrop()).isTrue();
        assertThat(composed.editsValue()).isTrue();
        assertThat(composed.isKeep()).isFalse();
    }

    @Test
    void resolveOnADropThrows() {
        assertThatThrownBy(() -> RecordEdit.drop().resolve(originalView()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("drop");
        assertThatThrownBy(() -> RecordEdit.keep().andThen(RecordEdit.drop()).resolve(originalView()))
                .isInstanceOf(IllegalStateException.class);
    }

    // --- associativity of the algebra over mixed triples ---

    @Test
    void andThenIsAssociativeAcrossRepresentativeTriples() {
        List<RecordEdit> edits = List.of(
                RecordEdit.value(bb("v")),
                RecordEdit.builder().key(bb("k")).build(),
                RecordEdit.builder().headers(h -> h.addLast("t", bytes("1"))).build(),
                RecordEdit.builder().setHeaders(List.of(header("fixed", "9"))).build(),
                RecordEdit.builder().clearValue().build());
        RecordView view = originalView();
        for (RecordEdit a : edits) {
            for (RecordEdit b : edits) {
                for (RecordEdit c : edits) {
                    ResolvedRecord left = a.andThen(b).andThen(c).resolve(view);
                    ResolvedRecord right = a.andThen(b.andThen(c)).resolve(view);
                    assertResolvedEquals(left, right);
                }
            }
        }
    }

    // --- helpers ---

    /** One record with two occurrences of header key "a", a "b" between them, key k and value v. */
    private static RecordView originalView() {
        MemoryRecords input = MemoryRecords.withRecords(5L, Compression.NONE,
                new SimpleRecord(TIMESTAMP, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8),
                        new Header[]{ wireHeader("a", "1"), wireHeader("b", "2"), wireHeader("a", "3") }));
        return views(input).get(0);
    }

    private static RecordEdit sampleEdit() {
        return RecordEdit.builder().key(bb("sample-key")).value(bb("sample-value"))
                .headers(h -> h.addLast("sample", bytes("s"))).build();
    }

    private static RecordEdit sampleEdit2() {
        return RecordEdit.builder().value(bb("other-value"))
                .headers(h -> h.removeAll("sample")).build();
    }

    private static List<RecordView> views(MemoryRecords input) {
        List<RecordView> views = new ArrayList<>();
        for (BatchView batch : RecordFrames.of(input).batches()) {
            for (RecordView view : batch.records()) {
                views.add(view);
            }
        }
        return views;
    }

    private static void assertResolvedEquals(ResolvedRecord actual, ResolvedRecord expected) {
        assertAll(
                () -> assertThat(bytes(actual.key())).isEqualTo(bytes(expected.key())),
                () -> assertThat(bytes(actual.value())).isEqualTo(bytes(expected.value())),
                () -> assertHeadersEqual(actual.headers(), expected.headers()),
                () -> assertThat(actual.timestamp()).isEqualTo(expected.timestamp()));
    }

    private static void assertHeadersEqual(List<HeaderView> actual, List<HeaderView> expected) {
        assertThat(actual).hasSameSizeAs(expected);
        for (int i = 0; i < actual.size(); i++) {
            assertThat(actual.get(i).name()).as("header %d name", i).isEqualTo(expected.get(i).name());
            assertThat(actual.get(i).value()).as("header %d value", i).isEqualTo(expected.get(i).value());
        }
    }

    private static void assertHeaderKeys(List<HeaderView> actual, String... expectedKeys) {
        assertThat(actual).extracting(HeaderView::name).containsExactly(expectedKeys);
    }

    private static Header wireHeader(String key, String value) {
        return new RecordHeader(key, bytes(value));
    }

    private static HeaderView header(String key, String value) {
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(bytes(value)).asReadOnlyBuffer());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        if (buffer == null) {
            return null;
        }
        ByteBuffer copy = buffer.duplicate();
        byte[] out = new byte[copy.remaining()];
        copy.get(out);
        return out;
    }

    private static ByteBuffer bb(String s) {
        return ByteBuffer.wrap(bytes(s));
    }

    private static String str(ByteBuffer buffer) {
        return StandardCharsets.UTF_8.decode(buffer.duplicate()).toString();
    }
}
