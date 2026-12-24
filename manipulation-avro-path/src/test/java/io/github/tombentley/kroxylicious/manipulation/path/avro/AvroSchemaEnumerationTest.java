/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.avro;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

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
}
