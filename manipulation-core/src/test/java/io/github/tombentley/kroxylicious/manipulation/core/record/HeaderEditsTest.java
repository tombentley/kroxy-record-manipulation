/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderEdits.WhenAbsent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeaderEditsTest {

    @Test
    void keepReturnsTheOriginalListUnchanged() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"));

        List<HeaderView> result = HeaderEdits.keep().apply(original);

        assertThat(result).isSameAs(original);
        assertThat(HeaderEdits.keep().isKeep()).isTrue();
    }

    @Test
    void freshBuilderProducesKeep() {
        assertThat(HeaderEdits.builder().build().isKeep()).isTrue();
    }

    @Test
    void removeAllRemovesDuplicatesAndPreservesOrder() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"), header("a", "3"), header("c", "4"), header("a", "5"));

        List<HeaderView> result = HeaderEdits.builder().removeAll("a").build().apply(original);

        assertThat(keys(result)).containsExactly("b", "c");
    }

    @Test
    void removeFirstRemovesOnlyTheFirstOccurrence() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        List<HeaderView> result = HeaderEdits.builder().removeFirst("a").build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
        assertThat(values(result)).containsExactly("2", "3");
    }

    @Test
    void removeLastRemovesOnlyTheLastOccurrence() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        List<HeaderView> result = HeaderEdits.builder().removeLast("a").build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
        assertThat(values(result)).containsExactly("1", "2");
    }

    @Test
    void removeOfMissingKeyIsANoOp() {
        List<HeaderView> original = headers(header("a", "1"));

        assertThat(keys(HeaderEdits.builder().removeFirst("missing").build().apply(original))).containsExactly("a");
        assertThat(keys(HeaderEdits.builder().removeLast("missing").build().apply(original))).containsExactly("a");
        assertThat(keys(HeaderEdits.builder().removeAll("missing").build().apply(original))).containsExactly("a");
    }

    @Test
    void addFirstPrependsAndAddLastAppends() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder()
                .addFirst("a", bytes("1"))
                .addLast("c", bytes("3"))
                .build()
                .apply(original);

        assertThat(keys(result)).containsExactly("a", "b", "c");
    }

    @Test
    void addedHeaderMayHaveNullValue() {
        List<HeaderView> result = HeaderEdits.builder().addLast("a", null).build().apply(headers());

        assertThat(result).hasSize(1);
        assertThat(result.get(0).name()).isEqualTo("a");
        assertThat(result.get(0).value()).isNull();
    }

    @Test
    void replaceFirstReplacesOnlyTheFirstOccurrence() {
        List<HeaderView> original = headers(header("a", "1"), header("a", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceFirst("a", bytes("X"), WhenAbsent.NOOP).build().apply(original);

        assertThat(values(result)).containsExactly("X", "2");
    }

    @Test
    void replaceLastReplacesOnlyTheLastOccurrence() {
        List<HeaderView> original = headers(header("a", "1"), header("a", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceLast("a", bytes("X"), WhenAbsent.NOOP).build().apply(original);

        assertThat(values(result)).containsExactly("1", "X");
    }

    @Test
    void replaceFirstWithNoAbsentWhenKeyMissingLeavesHeadersUnchanged() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.NOOP).build().apply(original);

        assertThat(result).isEqualTo(original);
    }

    @Test
    void replaceFirstWithAddFirstWhenAbsentPrepends() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.ADD_FIRST).build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
        assertThat(values(result)).containsExactly("1", "2");
    }

    @Test
    void replaceFirstWithAddLastWhenAbsentAppends() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceFirst("a", bytes("1"), WhenAbsent.ADD_LAST).build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
    }

    @Test
    void replaceLastWithAddFirstWhenAbsentPrepends() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceLast("a", bytes("1"), WhenAbsent.ADD_FIRST).build().apply(original);

        assertThat(keys(result)).containsExactly("a", "b");
    }

    @Test
    void replaceLastWithAddLastWhenAbsentAppends() {
        List<HeaderView> original = headers(header("b", "2"));

        List<HeaderView> result = HeaderEdits.builder().replaceLast("a", bytes("1"), WhenAbsent.ADD_LAST).build().apply(original);

        assertThat(keys(result)).containsExactly("b", "a");
    }

    @Test
    void whenAbsentIsIgnoredWhenKeyPresent() {
        List<HeaderView> original = headers(header("a", "1"));

        for (WhenAbsent whenAbsent : WhenAbsent.values()) {
            List<HeaderView> result = HeaderEdits.builder().replaceFirst("a", bytes("X"), whenAbsent).build().apply(original);
            assertThat(result).hasSize(1);
            assertThat(bytes(result.get(0))).isEqualTo(bytes("X"));
        }
    }

    @Test
    void operationsApplyInCallOrder() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"), header("a", "3"));

        List<HeaderView> result = HeaderEdits.builder()
                .removeAll("a")
                .addLast("c", bytes("9"))
                .replaceFirst("b", bytes("B"), WhenAbsent.NOOP)
                .build()
                .apply(original);

        assertThat(keys(result)).containsExactly("b", "c");
        assertThat(values(result)).containsExactly("B", "9");
    }

    @Test
    void patchDoesNotMutateTheOriginalList() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"));
        List<HeaderView> snapshot = List.copyOf(original);

        HeaderEdits.builder().removeAll("a").addLast("c", bytes("9")).build().apply(original);

        assertThat(original).isEqualTo(snapshot);
    }

    @Test
    void replaceWithReplacesHeadersWholesale() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"));

        List<HeaderView> result = HeaderEdits.replaceWith(List.of(header("x", "9"), header("y", "8"))).apply(original);

        assertThat(keys(result)).containsExactly("x", "y");
        assertThat(HeaderEdits.replaceWith(List.of(header("x", "9"))).isKeep()).isFalse();
    }

    @Test
    void clearRemovesEverything() {
        List<HeaderView> original = headers(header("a", "1"), header("b", "2"));

        assertThat(HeaderEdits.clear().apply(original)).isEmpty();
    }

    @Test
    void nullHeaderKeyIsRejected() {
        assertThatThrownBy(() -> HeaderEdits.builder().removeAll(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> HeaderEdits.builder().addLast(null, bytes("1")))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void nullWhenAbsentIsRejected() {
        assertThatThrownBy(() -> HeaderEdits.builder().replaceFirst("a", bytes("1"), null))
                .isInstanceOf(NullPointerException.class);
    }

    // --- helpers ---

    private static HeaderView header(String key, String value) {
        return new HeaderView(key, value == null ? null : ByteBuffer.wrap(bytes(value)).asReadOnlyBuffer());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bytes(HeaderView header) {
        ByteBuffer value = header.value();
        if (value == null) {
            return null;
        }
        byte[] out = new byte[value.remaining()];
        value.duplicate().get(out);
        return out;
    }

    private static List<HeaderView> headers(HeaderView... headers) {
        return List.of(headers);
    }

    private static List<String> keys(List<HeaderView> headers) {
        return headers.stream().map(HeaderView::name).toList();
    }

    private static List<String> values(List<HeaderView> headers) {
        return headers.stream()
                .map(h -> h.value() == null ? null : new String(bytes(h), StandardCharsets.UTF_8))
                .toList();
    }
}
