/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import java.util.Set;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroSchemaEnumerationTest {

    private static boolean candidates(Schema schema, String selector) {
        return AvroSchemaEnumeration.hasCandidates(schema, PathProgram.compile(selector));
    }

    @Test
    void rootProgramAlwaysHasCandidates() {
        assertThat(candidates(TestSchemas.STRING, "$")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$")).isTrue();
        assertThat(candidates(TestSchemas.NULLABLE_STRING, "$")).isTrue();
        assertThat(candidates(TestSchemas.EMPTY_RECORD, "$")).isTrue();
    }

    @Test
    void namesAgainstDeclaredFieldsHaveCandidates() {
        assertThat(candidates(TestSchemas.PAYMENT, "$.card")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.card.number")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.card.cvv")).isTrue();
        assertThat(candidates(TestSchemas.ORDER, "$.a.z")).isTrue();
    }

    @Test
    void namesAbsentEverywhereAreZeroCandidates() {
        assertThat(candidates(TestSchemas.PAYMENT, "$.typo")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.card.typo")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.card.number.typo")).isFalse();
        // schemas without maps: deep scan can prove absence
        assertThat(candidates(TestSchemas.ORDER, "$..typo")).isFalse();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$..typo")).isFalse();
    }

    @Test
    void deepScanCannotProveAbsenceThroughAMap() {
        // attrs is a map: any name is a possible key, so a deep scan reaching it never reports zero
        // candidates — the benign over-approximation direction
        assertThat(candidates(TestSchemas.PAYMENT, "$..typo")).isTrue();
    }

    @Test
    void deepScanFindsFieldsAtAnyDepthIncludingThroughMapsAndArrays() {
        assertThat(candidates(TestSchemas.PAYMENT, "$..cvv")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$..number")).isTrue();
        assertThat(candidates(TestSchemas.HOLDER_WITH_CARD_MAP, "$..cvv")).isTrue();
        // map names are always candidates, so a path through any key is a candidate
        assertThat(candidates(TestSchemas.HOLDER_WITH_CARD_MAP, "$.m.somekey.cvv")).isTrue();
    }

    @Test
    void unionBranchesAreAllExploredNeverDropped() {
        assertThat(candidates(TestSchemas.PAYMENT, "$.optional")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[*]")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[0].number")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[0].typo")).isFalse();
        // a nullable root disjoins into its branches
        assertThat(candidates(TestSchemas.NULLABLE_RECORD_X, "$.x")).isTrue();
        assertThat(candidates(TestSchemas.NULLABLE_STRING, "$.x")).isFalse();
    }

    @Test
    void recordLevelAbsenceIsNotSchemaAbsence() {
        // the positions exist in the schema; a given record may still hold null or nothing there
        assertThat(candidates(TestSchemas.PAYMENT, "$.optional")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[999].number")).isTrue();
    }

    @Test
    void arrayIndicesAreAlwaysCandidates() {
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens[0]")).isTrue();
        // over-approximated: a conforming array may be any length
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens[999999]")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens[*]")).isTrue();
        // indices select nothing on records and maps, names nothing on arrays
        assertThat(candidates(TestSchemas.PAYMENT, "$.card[0]")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.attrs[0]")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens.name")).isFalse();
        // ...and nothing inside the string elements an array of strings holds
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens[0].x")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.tokens[0][0]")).isFalse();
    }

    @Test
    void mapNamesAreAlwaysCandidates() {
        // over-approximated: any string is a possible key
        assertThat(candidates(TestSchemas.PAYMENT, "$.attrs.cvv")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.attrs['a/b']")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.attrs.*")).isTrue();
        // the value schema decides deeper segments
        assertThat(candidates(TestSchemas.PAYMENT, "$.attrs.cvv[0]")).isFalse(); // string values
        assertThat(candidates(TestSchemas.HOLDER_WITH_CARD_MAP, "$.m.anything.cvv")).isTrue(); // record values
    }

    @Test
    void wildcardAgainstAnEmptyRecordIsZeroCandidates() {
        assertThat(candidates(TestSchemas.EMPTY_RECORD, "$.*")).isFalse();
        assertThat(candidates(TestSchemas.EMPTY_RECORD, "$..*")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "$.*")).isTrue();
    }

    @Test
    void recursionTerminatesAndFindsTargetsAtAnyDepth() {
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$..value")).isTrue();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$.next")).isTrue();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$.next.value")).isTrue();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$.next.next.next.value")).isTrue();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$..typo")).isFalse();
        assertThat(candidates(TestSchemas.RECURSIVE_NODE, "$.next.next.typo")).isFalse();
    }

    @Test
    void segmentChainsPassThroughUnionMiddles() {
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[1].number")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "$.cards[1].number.typo")).isFalse();
    }

    @Test
    void pointerSpellingEnumeratesLikeTheSelector() {
        assertThat(candidates(TestSchemas.PAYMENT, "/card/number")).isTrue();
        assertThat(candidates(TestSchemas.PAYMENT, "/card/typo")).isFalse();
        assertThat(candidates(TestSchemas.PAYMENT, "/attrs/cvv")).isTrue();
    }

    @Test
    void hasCandidatesRejectsNullArguments() {
        assertThatThrownBy(() -> AvroSchemaEnumeration.hasCandidates(null, PathProgram.compile("$")))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AvroSchemaEnumeration.hasCandidates(TestSchemas.PAYMENT, null))
                .isInstanceOf(NullPointerException.class);
    }

    private static Set<Schema> candidatesOf(Schema schema, String selector) {
        return AvroSchemaEnumeration.candidateSchemas(schema, PathProgram.compile(selector));
    }

    @Test
    void candidateSchemasExpandsUnionsToTheirBranches() {
        Set<Schema> candidates = candidatesOf(TestSchemas.PAYMENT, "$.optional");
        assertThat(candidates).containsExactlyInAnyOrder(
                Schema.create(Schema.Type.NULL),
                Schema.create(Schema.Type.STRING));

        // a union inside an array expands the same way
        Set<Schema> cards = candidatesOf(TestSchemas.PAYMENT, "$.cards[*]");
        assertThat(cards.stream().map(Schema::getType)).containsExactlyInAnyOrder(
                Schema.Type.NULL, Schema.Type.RECORD);

        // the root program on a union-typed root returns the branches, never the union itself
        Set<Schema> root = candidatesOf(TestSchemas.NULLABLE_STRING, "$");
        assertThat(root).containsExactlyInAnyOrder(
                Schema.create(Schema.Type.NULL),
                Schema.create(Schema.Type.STRING));
        assertThat(root).noneMatch(candidate -> candidate.getType() == Schema.Type.UNION);
    }

    @Test
    void candidateSchemasReportsZeroForADeadSelector() {
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.typo")).isEmpty();
        assertThat(candidatesOf(TestSchemas.EMPTY_RECORD, "$.*")).isEmpty();
    }

    @Test
    void candidateSchemasCollectsNamedAndNumericPositions() {
        // record wildcard: every field schema
        Set<Schema> fields = candidatesOf(TestSchemas.ORDER, "$.*");
        assertThat(fields).containsExactlyInAnyOrder(
                Schema.create(Schema.Type.INT),
                TestSchemas.ORDER.getField("a").schema(),
                TestSchemas.ORDER.getField("c").schema());

        // index against an array: the element schema
        assertThat(candidatesOf(TestSchemas.ORDER, "$.c[0]")).containsExactly(
                Schema.create(Schema.Type.INT));

        // map name: the value schema, any key possible
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.attrs.anything")).containsExactly(
                Schema.create(Schema.Type.STRING));
    }

    @Test
    void candidateSchemasReachesEveryLevelOfARecursiveType() {
        Set<Schema> values = candidatesOf(TestSchemas.RECURSIVE_NODE, "$..value");
        assertThat(values).containsExactly(TestSchemas.RECURSIVE_NODE.getField("value").schema());
    }

    @Test
    void candidateSchemasCarriesLogicalTypesAndNamedTypes() {
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.amount"))
                .containsExactly(TestSchemas.PAYMENT.getField("amount").schema());
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.card"))
                .containsExactly(TestSchemas.CARD);
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.cardType"))
                .containsExactly(TestSchemas.CARD_TYPE);
        assertThat(candidatesOf(TestSchemas.PAYMENT, "$.pan"))
                .containsExactly(TestSchemas.PAN);
    }

    @Test
    void candidateSchemasRejectsNullArguments() {
        assertThatThrownBy(() -> AvroSchemaEnumeration.candidateSchemas(null, PathProgram.compile("$")))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AvroSchemaEnumeration.candidateSchemas(TestSchemas.PAYMENT, null))
                .isInstanceOf(NullPointerException.class);
    }

}
