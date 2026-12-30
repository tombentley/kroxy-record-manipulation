/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroPathBindingTest {

    private record Collected(String locator, Object value, Schema position) {}

    private static List<Collected> walk(Object root, Schema schema, String selector) {
        return walk(root, schema, PathProgram.compile(selector));
    }

    private static List<Collected> walk(Object root, Schema schema, PathProgram program) {
        List<Collected> matches = new ArrayList<>();
        AvroPathBinding.forEachMatch(root, schema, program,
                match -> matches.add(new Collected(match.locator(), match.value(), (Schema) match.position())));
        return matches;
    }

    private static List<String> locators(Object root, Schema schema, String selector) {
        return walk(root, schema, selector).stream().map(Collected::locator).toList();
    }

    private static GenericData.Record payment() {
        GenericData.Record card = new GenericData.Record(TestSchemas.CARD);
        card.put("number", new Utf8("4111111111111111"));
        card.put("cvv", new Utf8("123"));

        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("k", new Utf8("v"));
        attrs.put("a/b", new Utf8("escaped"));
        attrs.put("c~d", new Utf8("tilde"));
        attrs.put("", new Utf8("empty key"));

        GenericData.Record payment = new GenericData.Record(TestSchemas.PAYMENT);
        payment.put("card", card);
        payment.put("tokens", new ArrayList<>(List.of(new Utf8("a"), new Utf8("b"), new Utf8("c"))));
        payment.put("attrs", attrs);
        payment.put("cardType", new GenericData.EnumSymbol(TestSchemas.CARD_TYPE, "VISA"));
        payment.put("pan", new GenericData.Fixed(TestSchemas.PAN, new byte[8]));
        payment.put("amount", new BigDecimal("12.34"));
        payment.put("optional", null);
        payment.put("cards", new ArrayList<>(Arrays.asList(null, card)));
        return payment;
    }

    private static GenericData.Record order() {
        GenericData.Record inner = new GenericData.Record(TestSchemas.ORDER.getField("a").schema());
        inner.put("z", 10);
        inner.put("y", 20);
        GenericData.Record order = new GenericData.Record(TestSchemas.ORDER);
        order.put("b", 1);
        order.put("a", inner);
        order.put("c", new ArrayList<>(List.of(3, 4)));
        return order;
    }

    @Test
    void rootMatchCarriesEmptyLocatorAndTheRootSchema() {
        GenericData.Record payment = payment();
        List<Collected> matches = walk(payment, TestSchemas.PAYMENT, "$");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEmpty();
            assertThat(match.value()).isSameAs(payment);
            assertThat(match.position()).isSameAs(TestSchemas.PAYMENT);
        });
    }

    @Test
    void nullRootUnderANullableSchemaIsALegitimatePosition() {
        List<Collected> matches = walk(null, TestSchemas.NULLABLE_STRING, "$");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEmpty();
            assertThat(match.value()).isNull();
            assertThat(match.position()).isSameAs(TestSchemas.NULLABLE_STRING);
        });
        assertThat(walk(null, TestSchemas.NULLABLE_STRING, "$.x")).isEmpty();
        assertThat(walk(new Utf8("hi"), TestSchemas.NULLABLE_STRING, "$")).singleElement()
                .satisfies(match -> assertThat(match.value()).isEqualTo(new Utf8("hi")));
    }

    @Test
    void nestedRecordFieldsSelectByName() {
        GenericData.Record payment = payment();
        List<Collected> matches = walk(payment, TestSchemas.PAYMENT, "$.card.number");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEqualTo("/card/number");
            assertThat(((CharSequence) match.value()).toString()).isEqualTo("4111111111111111");
            assertThat(match.position()).isSameAs(TestSchemas.CARD.getField("number").schema());
        });
        Collected cardMatch = walk(payment, TestSchemas.PAYMENT, "$.card").get(0);
        assertThat(cardMatch.locator()).isEqualTo("/card");
        assertThat(cardMatch.position()).isSameAs(TestSchemas.CARD);
        assertThat(cardMatch.value()).isSameAs(payment.get("card"));
        // a field the record does not declare matches nothing
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.card.absent")).isEmpty();
    }

    @Test
    void arrayIndicesSelectInBoundsAndIgnoreTheRest() {
        GenericData.Record payment = payment();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.tokens[1]")).containsExactly("/tokens/1");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.tokens[3]")).isEmpty();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.tokens[2147483647]")).isEmpty();
        // a name selects nothing on an array, an index nothing on a record
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.tokens.name")).isEmpty();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.card[0]")).isEmpty();
    }

    @Test
    void mapKeysSelectByNameAndEscapeInTheLocator() {
        GenericData.Record payment = payment();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs.k")).containsExactly("/attrs/k");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs['a/b']")).containsExactly("/attrs/a~1b");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs['c~d']")).containsExactly("/attrs/c~0d");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs['']")).containsExactly("/attrs/");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs.absent")).isEmpty();
    }

    @Test
    void wildcardSelectsEveryFieldElementAndEntry() {
        GenericData.Record payment = payment();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.*")).containsExactly(
                "/card", "/tokens", "/attrs", "/cardType", "/pan", "/amount", "/optional", "/cards");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.tokens[*]"))
                .containsExactly("/tokens/0", "/tokens/1", "/tokens/2");
        // map entries in the datum map's iteration order — insertion order here
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.attrs.*"))
                .containsExactly("/attrs/k", "/attrs/a~1b", "/attrs/c~0d", "/attrs/");
    }

    @Test
    void deepScanSelectsAtEveryDepth() {
        GenericData.Record payment = payment();
        // cvv under the nested card record and inside a union-typed array element; the null element matches nothing
        assertThat(locators(payment, TestSchemas.PAYMENT, "$..cvv"))
                .containsExactly("/card/cvv", "/cards/1/cvv");
        assertThat(locators(payment, TestSchemas.PAYMENT, "$..number"))
                .containsExactly("/card/number", "/cards/1/number");
    }

    @Test
    void deepScanMatchesMapKeysAndMapValueFieldsInPreOrder() {
        Schema holder = TestSchemas.HOLDER_WITH_CARD_MAP;
        GenericData.Record card = new GenericData.Record(TestSchemas.MCARD);
        card.put("cvv", new Utf8("123"));
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("cvv", card);
        GenericData.Record holderRecord = new GenericData.Record(holder);
        holderRecord.put("m", m);
        assertThat(locators(holderRecord, holder, "$..cvv"))
                .containsExactly("/m/cvv", "/m/cvv/cvv");
    }

    @Test
    void descendantAxisAppliesAtRootLevelToo() {
        GenericData.Record card = new GenericData.Record(TestSchemas.MCARD);
        card.put("cvv", new Utf8("123"));
        assertThat(locators(card, TestSchemas.MCARD, "$..cvv")).containsExactly("/cvv");
    }

    @Test
    void deepScanWildcardDeliversEveryPositionInPreOrder() {
        GenericData.Record order = order();
        assertThat(locators(order, TestSchemas.ORDER, "$..*"))
                .containsExactly("/b", "/a", "/c", "/a/z", "/a/y", "/c/0", "/c/1");
    }

    @Test
    void unionsContributeNoLocatorSegmentAndKeepTheUnionAsThePosition() {
        GenericData.Record payment = payment();
        // optional is ["null", "string"] currently null — still a position, value null, position the union
        List<Collected> matches = walk(payment, TestSchemas.PAYMENT, "$.optional");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEqualTo("/optional");
            assertThat(match.value()).isNull();
            assertThat(match.position()).isSameAs(TestSchemas.OPTIONAL);
        });
        // same slot holding the string branch: value is the branch value, position still the union
        payment.put("optional", new Utf8("present"));
        Collected present = walk(payment, TestSchemas.PAYMENT, "$.optional").get(0);
        assertThat(present.value()).isEqualTo(new Utf8("present"));
        assertThat(present.position()).isSameAs(TestSchemas.OPTIONAL);
    }

    @Test
    void nullableArrayElementsHoldingNullArePositions() {
        GenericData.Record payment = payment();
        List<Collected> matches = walk(payment, TestSchemas.PAYMENT, "$.cards[*]");
        assertThat(matches).hasSize(2);
        assertThat(matches.get(0).locator()).isEqualTo("/cards/0");
        assertThat(matches.get(0).value()).isNull();
        assertThat(matches.get(0).position()).isSameAs(TestSchemas.CARDS_ELEMENT);
        assertThat(matches.get(1).locator()).isEqualTo("/cards/1");
        assertThat(matches.get(1).value()).isInstanceOf(GenericRecord.class);
        assertThat(matches.get(1).position()).isSameAs(TestSchemas.CARDS_ELEMENT);
    }

    @Test
    void selectionContinuesBelowAUnion() {
        GenericData.Record payment = payment();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.cards[1].number")).containsExactly("/cards/1/number");
        // the null branch has no children: no match, no error
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.cards[0].number")).isEmpty();
        assertThat(locators(payment, TestSchemas.PAYMENT, "$.optional.x")).isEmpty();
    }

    @Test
    void enumFixedBytesAndDecimalPositionsCarryTheirSchemas() {
        GenericData.Record payment = payment();
        Collected cardType = walk(payment, TestSchemas.PAYMENT, "$.cardType").get(0);
        assertThat(cardType.position().getType()).isEqualTo(Schema.Type.ENUM);
        assertThat(cardType.value()).isInstanceOf(GenericData.EnumSymbol.class);

        Collected pan = walk(payment, TestSchemas.PAYMENT, "$.pan").get(0);
        assertThat(pan.position().getType()).isEqualTo(Schema.Type.FIXED);
        assertThat(pan.value()).isInstanceOf(GenericData.Fixed.class);

        Collected amount = walk(payment, TestSchemas.PAYMENT, "$.amount").get(0);
        assertThat(amount.position().getType()).isEqualTo(Schema.Type.BYTES);
        assertThat(amount.position().getLogicalType().getName()).isEqualTo("decimal");
        assertThat(amount.value()).isEqualTo(new BigDecimal("12.34"));
    }

    @Test
    void valuesAreDeliveredByReferenceNotCopied() {
        GenericData.Record payment = payment();
        assertThat(walk(payment, TestSchemas.PAYMENT, "$.card").get(0).value()).isSameAs(payment.get("card"));
        assertThat(walk(payment, TestSchemas.PAYMENT, "$.tokens").get(0).value()).isSameAs(payment.get("tokens"));
        assertThat(walk(payment, TestSchemas.PAYMENT, "$.attrs").get(0).value()).isSameAs(payment.get("attrs"));
    }

    @Test
    void pointerSpellingMatchesTheSamePositions() {
        GenericData.Record payment = payment();
        assertThat(locators(payment, TestSchemas.PAYMENT, "/card/number")).containsExactly("/card/number");
        assertThat(locators(payment, TestSchemas.PAYMENT, "/attrs/a~1b")).containsExactly("/attrs/a~1b");
    }

    @Test
    void replaceWritesRecordFieldsInPlace() {
        GenericData.Record payment = payment();
        Object result = AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.card.number"),
                match -> match.replace(new Utf8("0000-0000-0000-0000")));
        assertThat(result).isSameAs(payment);
        assertThat(((GenericRecord) payment.get("card")).get("number")).isEqualTo(new Utf8("0000-0000-0000-0000"));
    }

    @Test
    void replaceWritesArrayElementsInPlace() {
        GenericData.Record payment = payment();
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.tokens[1]"),
                match -> match.replace(new Utf8("replaced")));
        assertThat(((List<?>) payment.get("tokens"))).extracting(Object::toString)
                .containsExactly("a", "replaced", "c");
    }

    @Test
    void replaceWritesMapValuesInPlace() {
        GenericData.Record payment = payment();
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.attrs.k"),
                match -> match.replace(new Utf8("masked")));
        assertThat(((Map<?, ?>) payment.get("attrs")).get("k")).isEqualTo(new Utf8("masked"));
    }

    @Test
    void replaceOnRootReturnsTheReplacement() {
        GenericData.Record payment = payment();
        Utf8 replacement = new Utf8("whole");
        Object result = AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$"),
                match -> match.replace(replacement));
        assertThat(result).isSameAs(replacement);
    }

    @Test
    void replaceAcceptsNullAndNeverValidatesConformance() {
        GenericData.Record payment = payment();
        // Avro's null value is the Java null: accepted into any slot
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.card.number"),
                match -> match.replace(null));
        assertThat(((GenericRecord) payment.get("card")).get("number")).isNull();
        // conforming to the position schema is the caller's job — the walker splices, the encode fails closed
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.tokens[0]"),
                match -> match.replace(42));
        assertThat(payment.get("tokens")).isEqualTo(List.of(42, new Utf8("b"), new Utf8("c")));
    }

    @Test
    void replacingAnAncestorDoesNotAffectMatchesAlreadyMaterialised() {
        GenericData.Record order = order();
        List<String> seen = new ArrayList<>();
        List<Object> seenValues = new ArrayList<>();
        AvroPathBinding.forEachMatch(order, TestSchemas.ORDER, PathProgram.compile("$..*"), match -> {
            if (match.locator().equals("/a")) {
                match.replace(99);
            }
            seen.add(match.locator());
            seenValues.add(match.value());
        });
        assertThat(seen).containsExactly("/b", "/a", "/c", "/a/z", "/a/y", "/c/0", "/c/1");
        assertThat(seenValues.get(3)).isEqualTo(10); // delivered from the detached subtree
        assertThat(order.get("a")).isEqualTo(99);
    }

    @Test
    void treeDeeperThanTheDepthCapFailsTheWalk() {
        GenericRecord bottom = new GenericData.Record(TestSchemas.RECURSIVE_NODE);
        bottom.put("value", new Utf8("bottom"));
        bottom.put("next", null);
        GenericRecord current = bottom;
        for (int i = 0; i < 1100; i++) {
            GenericRecord node = new GenericData.Record(TestSchemas.RECURSIVE_NODE);
            node.put("value", new Utf8("v"));
            node.put("next", current);
            current = node;
        }
        GenericRecord root = current;
        assertThatThrownBy(() -> walk(root, TestSchemas.RECURSIVE_NODE, "$..zzz"))
                .isInstanceOf(PathTooDeepException.class);
        // a bounded child-axis program never descends that far
        assertThat(walk(root, TestSchemas.RECURSIVE_NODE, "$.next.next")).isNotEmpty();
    }

    @Test
    void forEachMatchRejectsNullArguments() {
        GenericData.Record payment = payment();
        assertThatThrownBy(() -> AvroPathBinding.forEachMatch(payment, null, PathProgram.compile("$"), match -> {
        })).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, null, match -> {
        })).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$"), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void schemaEnumerationAgreesWithTheWalkWhereItMust() {
        GenericData.Record payment = payment();
        // a walk match implies candidates existed
        PathProgram matching = PathProgram.compile("$.card.cvv");
        assertThat(AvroSchemaEnumeration.hasCandidates(TestSchemas.PAYMENT, matching)).isTrue();
        assertThat(walk(payment, TestSchemas.PAYMENT, matching)).isNotEmpty();

        // candidates but record-level absence: cards[0] is the null branch — normal, matches nothing
        PathProgram absent = PathProgram.compile("$.cards[0].number");
        assertThat(AvroSchemaEnumeration.hasCandidates(TestSchemas.PAYMENT, absent)).isTrue();
        assertThat(walk(payment, TestSchemas.PAYMENT, absent)).isEmpty();

        // zero candidates: no conforming datum under this schema could ever match
        PathProgram dead = PathProgram.compile("$.card.absent");
        assertThat(AvroSchemaEnumeration.hasCandidates(TestSchemas.PAYMENT, dead)).isFalse();
        assertThat(walk(payment, TestSchemas.PAYMENT, dead)).isEmpty();
    }

    @Test
    void matchFollowsTheCoreContract() {
        // the predicate seam is consulted before delivery, with the slot schema as the position
        GenericData.Record payment = payment();
        List<Schema> delivered = new ArrayList<>();
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.*"),
                match -> delivered.add((Schema) match.position()));
        assertThat(delivered).containsExactly(
                TestSchemas.CARD,
                TestSchemas.PAYMENT.getField("tokens").schema(),
                TestSchemas.PAYMENT.getField("attrs").schema(),
                TestSchemas.CARD_TYPE,
                TestSchemas.PAN,
                TestSchemas.PAYMENT.getField("amount").schema(),
                TestSchemas.OPTIONAL,
                TestSchemas.PAYMENT.getField("cards").schema());
        // Match.value()/replace() round-trip through the core interface
        List<Match> raw = new ArrayList<>();
        AvroPathBinding.forEachMatch(payment, TestSchemas.PAYMENT, PathProgram.compile("$.card.cvv"), raw::add);
        Match match = raw.get(0);
        assertThat(((CharSequence) match.value()).toString()).isEqualTo("123");
        match.replace(new Utf8("000"));
        assertThat(((GenericRecord) payment.get("card")).get("cvv")).isEqualTo(new Utf8("000"));
    }

    @Test
    void selectionWorksOnReaderProducedTreesWithUtf8MapKeys() throws Exception {
        // the other map tests use hand-built trees with String keys; real registry-produced trees carry
        // Utf8 keys — this regression pins the lookup path (Avro readers materialise map keys as Utf8)
        GenericData.Record payment = payment();
        // the writer has no BigDecimal→bytes conversion registered by default; hand it the raw unscaled bytes
        payment.put("amount", ByteBuffer.wrap(java.math.BigInteger.valueOf(1234).toByteArray()));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        org.apache.avro.io.BinaryEncoder encoder = org.apache.avro.io.EncoderFactory.get().binaryEncoder(out, null);
        new org.apache.avro.generic.GenericDatumWriter<GenericData.Record>(TestSchemas.PAYMENT).write(payment, encoder);
        encoder.flush();
        Object tree = new org.apache.avro.generic.GenericDatumReader<>(TestSchemas.PAYMENT).read(null,
                org.apache.avro.io.DecoderFactory.get().binaryDecoder(out.toByteArray(), null));

        assertThat(locators(tree, TestSchemas.PAYMENT, "$.attrs.k")).containsExactly("/attrs/k");
        assertThat(locators(tree, TestSchemas.PAYMENT, "$.attrs['a/b']")).containsExactly("/attrs/a~1b");
        assertThat(locators(tree, TestSchemas.PAYMENT, "$.attrs.*"))
                .containsExactlyInAnyOrder("/attrs/k", "/attrs/a~1b", "/attrs/c~0d", "/attrs/");
        assertThat(locators(tree, TestSchemas.PAYMENT, "$..cvv"))
                .containsExactly("/card/cvv", "/cards/1/cvv");
        assertThat(locators(tree, TestSchemas.PAYMENT, "$.attrs.absent")).isEmpty();
    }
}
