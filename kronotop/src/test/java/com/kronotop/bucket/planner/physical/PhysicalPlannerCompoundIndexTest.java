/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.kronotop.bucket.planner.physical;

import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.IndexStatus;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.bucket.index.TestIndexDefinitions;
import com.kronotop.bucket.planner.Operator;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PhysicalPlannerCompoundIndexTest extends BasePhysicalPlannerTest {

    void createCompoundIndex(CompoundIndexDefinition definition) {
        createIndexThenWaitForReadiness(definition);
        metadata = refreshBucketMetadata(TEST_NAMESPACE, TEST_BUCKET);
    }

    void createSingleFieldIndex(SingleFieldIndexDefinition definition) {
        createIndexThenWaitForReadiness(definition);
        metadata = refreshBucketMetadata(TEST_NAMESPACE, TEST_BUCKET);
    }

    @Test
    void shouldEmitCompoundIndexScanForTwoFieldEqMatch() {
        // Behavior: AND(a=1, b=2) with compound(a,b) should produce a PhysicalCompoundIndexScan
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_ab", scan.index().name());
        assertEquals(2, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals("b", scan.filters().get(1).selector());
        assertEquals(Operator.EQ, scan.filters().get(1).op());
    }

    @Test
    void shouldEmitCompoundIndexScanForThreeFieldEqMatch() {
        // Behavior: AND(a=1, b=2, c=3) with compound(a,b,c) should produce a PhysicalCompoundIndexScan
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2, 'c': 3 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(3, scan.filters().size());
    }

    @Test
    void shouldEmitCompoundIndexScanForPrefixMatch() {
        // Behavior: AND(a=1, b=2) with compound(a,b,c) should produce a PhysicalCompoundIndexScan (prefix of 2)
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals("b", scan.filters().get(1).selector());
    }

    @Test
    void shouldEmitCompoundIndexScanForEqPrefixPlusRange() {
        // Behavior: AND(a=1, b>5) with compound(a,b) should produce a PhysicalCompoundIndexScan with EQ+GT filters
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$gt': 5 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals(Operator.GT, scan.filters().get(1).op());
    }

    @Test
    void shouldEmitCompoundIndexScanForEqPrefixPlusLteRange() {
        // Behavior: AND(a=1, b<=10) with compound(a,b) should produce a PhysicalCompoundIndexScan
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$lte': 10 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals(Operator.LTE, scan.filters().get(1).op());
    }

    @Test
    void shouldIncludeMultipleRangeFiltersOnLastField() {
        // Behavior: AND(a=1, b>5, b<10) with compound(a,b) should produce a PhysicalCompoundIndexScan with 3 filters
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$gt': 5, '$lt': 10 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(3, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        // The two range filters on b
        assertEquals("b", scan.filters().get(1).selector());
        assertEquals("b", scan.filters().get(2).selector());
    }

    @Test
    void shouldEmitCompoundScanForSingleFieldPrefixMatch() {
        // Behavior: AND(a=1, c=3) with compound(a,b,c) should produce a compound scan for
        // the leading prefix field 'a', with 'c' as residual (gap at b stops prefix walk).
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'c': 3 }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertInstanceOf(PhysicalCompoundIndexScan.class, and.children().get(0));
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) and.children().get(0);
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.EQ, scan.filters().getFirst().op());
    }

    @Test
    void shouldEmitCompoundScanWithNeAsResidual() {
        // Behavior: AND(a=1, b!=2) with compound(a,b) should produce a compound scan for
        // the leading prefix 'a', with NE on 'b' as residual (NE is not compound-indexable).
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$ne': 2 } }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertInstanceOf(PhysicalCompoundIndexScan.class, and.children().get(0));
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) and.children().get(0);
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.EQ, scan.filters().getFirst().op());
    }

    @Test
    void shouldNotEmitCompoundIndexScanForTypeMismatch() {
        // Behavior: AND(a="str", b=2) with compound(a:INT32, b:INT32) should NOT produce a compound scan
        // because type mismatch on 'a'
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 'str', 'b': 2 }");

        assertFalse(result instanceof PhysicalCompoundIndexScan);
    }

    @Test
    void shouldPreferCompoundIndexWithMoreMatchedFields() {
        // Behavior: Two compound indexes available, should pick the one matching more fields
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2, 'c': 3 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_abc", scan.index().name());
        assertEquals(3, scan.filters().size());
    }

    @Test
    void shouldLeaveUnmatchedFiltersInAnd() {
        // Behavior: AND(a=1, b=2, c=3) with compound(a,b) should produce
        // PhysicalAnd(PhysicalCompoundIndexScan(a,b), remaining(c))
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2, 'c': 3 }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertEquals(2, and.children().size());

        // First child should be the compound index scan
        assertInstanceOf(PhysicalCompoundIndexScan.class, and.children().get(0));
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) and.children().get(0);
        assertEquals(2, scan.filters().size());

        // Second child should be a full scan for 'c' (no single-field index on c)
        assertInstanceOf(PhysicalFullScan.class, and.children().get(1));
    }

    @Test
    void shouldFallBackToSingleFieldIndexesWhenNoCompoundMatch() {
        // Behavior: No compound index defined, should use existing single-field behavior
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_a", "a", BsonType.INT32
                , false));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2 }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        // a should get an index scan, b should get a full scan
        boolean hasIndexScan = false;
        boolean hasFullScan = false;
        for (PhysicalNode child : and.children()) {
            if (child instanceof PhysicalIndexScan) hasIndexScan = true;
            if (child instanceof PhysicalFullScan) hasFullScan = true;
        }
        assertTrue(hasIndexScan);
        assertTrue(hasFullScan);
    }

    @Test
    void shouldEmitCompoundScanForRangeOnFirstFieldWithResidual() {
        // Behavior: AND(a>5, b=2) with compound(a,b) should produce a compound scan for a>5
        // on the leading prefix. Range stops prefix walk, so b=2 becomes residual.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$gt': 5 }, 'b': 2 }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertInstanceOf(PhysicalCompoundIndexScan.class, and.children().get(0));
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) and.children().get(0);
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.GT, scan.filters().getFirst().op());
    }

    // Sort-aware compound index selection

    @Test
    void shouldEmitCompoundIndexScanForSingleEqFilterWithSortBy() {
        // Behavior: A single EQ filter with sortByField matching the next compound index field
        // should produce a PhysicalCompoundIndexScan, enabling index-provided sort order.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_cat_pri", scan.index().name());
        assertEquals(1, scan.filters().size());
        assertEquals("category", scan.filters().getFirst().selector());
        assertEquals(Operator.EQ, scan.filters().getFirst().op());
    }

    @Test
    void shouldEmitCompoundScanForSingleFilterWithoutSortBy() {
        // Behavior: A single filter on the leading prefix field should use compound index
        // even without sortByField, since the leading prefix scan is valid.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("category", scan.filters().getFirst().selector());
    }

    @Test
    void shouldEmitCompoundScanForSingleFilterWithSortByOnUnrelatedField() {
        // Behavior: A single filter on the leading prefix field should use compound index
        // even when sortByField does not match the next field. The compound scan is still
        // more efficient than a full scan.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }", "unrelated");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("category", scan.filters().getFirst().selector());
    }

    @Test
    void shouldEmitCompoundScanForSingleRangeFilterWithSortBy() {
        // Behavior: A range filter on the leading prefix field should use compound index.
        // Sort order on the next field is not guaranteed across different prefix values,
        // but the compound scan is still more efficient than a full scan.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': { '$gt': 'a' } }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("category", scan.filters().getFirst().selector());
        assertEquals(Operator.GT, scan.filters().getFirst().op());
    }

    @Test
    void shouldPreferCompoundIndexOverSingleFieldIndexWhenSortByMatches() {
        // Behavior: When both a single-field index and a compound index exist,
        // the compound index should be preferred when sortByField matches.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_cat", "category", BsonType.STRING, false));
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_cat_pri", scan.index().name());
    }

    @Test
    void shouldEmitCompoundIndexScanForAndWithSingleMatchAndSortBy() {
        // Behavior: In an AND query where only one child matches the compound index prefix,
        // the compound index should still be selected when sortByField covers the next field.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs', 'status': 'open' }", "priority");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        boolean hasCompoundScan = and.children().stream()
                .anyMatch(c -> c instanceof PhysicalCompoundIndexScan);
        assertTrue(hasCompoundScan, "AND should contain a PhysicalCompoundIndexScan");
    }

    @Test
    void shouldEmitCompoundScanForSingleFilterEvenWithSortByOnThirdField() {
        // Behavior: A single EQ filter on the leading prefix field 'a' should use compound index.
        // Sort on 'c' is not provided by the index (next field is 'b'), but the compound scan
        // is still more efficient than a full scan.
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1 }", "c");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
    }

    @Test
    void shouldEmitCompoundIndexScanForMultipleEqPrefixWithSortBy() {
        // Behavior: Two EQ filters satisfy the minimum-2 requirement, and the compound index
        // also provides natural sort order on the third field when it matches sortByField.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_stat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs', 'status': 'open' }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals("category", scan.filters().get(0).selector());
        assertEquals("status", scan.filters().get(1).selector());
    }

    @Test
    void shouldSelectCompoundIndexMatchingSortByField() {
        // Behavior: When multiple compound indexes exist and only one has sortByField
        // as the next field after the EQ prefix, the matching compound index is selected.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_ts", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("created_at", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }", "created_at");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_cat_ts", scan.index().name());
    }

    @Test
    void shouldEmitCompoundScanWhenSortByMatchesEqFilterField() {
        // Behavior: A single EQ filter on the leading prefix field should use compound index.
        // SortBy matching the same EQ field is trivially satisfied (all values identical).
        createCompoundIndex(CompoundIndexDefinition.create("idx_pri_cat", List.of(
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'priority': 5 }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("priority", scan.filters().getFirst().selector());
    }

    @Test
    void shouldEmitCompoundIndexScanPerValueForInOperatorWithSortByOnNextField() {
        // Behavior: with a compound index on (category, priority) and no index on category, the
        // query category $in [bugs, features] with SORTBY priority plans an OR of two compound
        // scans on idx_cat_pri, each with an EQ filter on one category value.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': { '$in': ['bugs', 'features'] } }", "priority");

        assertInstanceOf(PhysicalOr.class, result);
        PhysicalOr or = (PhysicalOr) result;
        assertEquals(2, or.children().size());
        for (PhysicalNode child : or.children()) {
            assertInstanceOf(PhysicalCompoundIndexScan.class, child);
            PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) child;
            assertEquals("idx_cat_pri", scan.index().name());
            assertEquals(1, scan.filters().size());
            assertEquals("category", scan.filters().getFirst().selector());
            assertEquals(Operator.EQ, scan.filters().getFirst().op());
        }
    }

    @Test
    void shouldEmitSingleCompoundIndexScanForSingleValueInWithSortBy() {
        // Behavior: with a compound index on (a, b), the query a $in [1] AND b > 5 with SORTBY b
        // plans one compound scan on idx_ab with a = 1 and b > 5 as index filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$in': [1] }, 'b': { '$gt': 5 } }", "b");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_ab", scan.index().name());
        assertEquals(2, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals("b", scan.filters().get(1).selector());
        assertEquals(Operator.GT, scan.filters().get(1).op());
    }

    @Test
    void shouldEmitCompoundIndexScanWhenMultipleCompoundsMatchSortBy() {
        // Behavior: When multiple compound indexes both have sortByField as the next
        // field after the EQ prefix, one of them is selected.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri_ts", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("created_at", BsonType.INT64, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'category': 'bugs' }", "priority");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
    }

    @Test
    void shouldEmitCompoundIndexScanForEmptyNinWithTwoSortFields() {
        // Behavior: A query with tags $nin [] matches every document, like an empty query. With
        // SORTBY status ASC, age ASC and a compound index (status, age) it produces a
        // PhysicalCompoundIndexScan on that index with no filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQueryWithSortBy("{ 'tags': { '$nin': [] } }", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC)), null);

        PhysicalCompoundIndexScan scan = assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        assertEquals("idx_status_age", scan.index().name());
        assertTrue(scan.filters().isEmpty());
    }

    @Test
    void shouldKeepPhysicalTrueInsideElemMatchWithTwoSortFields() {
        // Behavior: A compound index (status, age) and SORTBY status ASC, age ASC. A query with
        // scores $elemMatch $nin [] produces a PhysicalElemMatch with a PhysicalTrue sub-plan.
        // The always-true condition inside $elemMatch does not become a compound index scan.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQueryWithSortBy("{ 'scores': { '$elemMatch': { '$nin': [] } } }", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC)), null);

        PhysicalElemMatch elemMatch = assertInstanceOf(PhysicalElemMatch.class, result);
        assertEquals("scores", elemMatch.selector());
        assertInstanceOf(PhysicalTrue.class, elemMatch.subPlan());
    }

    @Test
    void shouldEmitCompoundIndexScanForEmptyQueryWithTwoSortFields() {
        // Behavior: An empty query with SORTBY status ASC, age ASC and a compound index
        // (status, age) produces a PhysicalCompoundIndexScan on that index with no filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQueryWithSortBy("{}", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC)), null);

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_status_age", scan.index().name());
        assertTrue(scan.filters().isEmpty());
    }

    @Test
    void shouldKeepPhysicalTrueWhenNoCompoundIndexProvidesSortFields() {
        // Behavior: An empty query with SORTBY age ASC, status ASC and a compound index
        // (status, age) stays a PhysicalTrue, because the index has the fields in another order.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQueryWithSortBy("{}", List.of(
                new SortField("age", SortDirection.ASC), new SortField("status", SortDirection.ASC)), null);

        assertInstanceOf(PhysicalTrue.class, result);
    }

    @Test
    void shouldEmitCompoundIndexScanForRangeFilterWithTwoSortFields() {
        // Behavior: A single-field index on status and a compound index (status, age). A query
        // with status > 'a' and SORTBY status ASC, age ASC produces a PhysicalCompoundIndexScan on
        // the compound index with one GT filter.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_status", "status", BsonType.STRING, false));
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQueryWithSortBy("{ 'status': { '$gt': 'a' } }", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC)), null);

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_status_age", scan.index().name());
        assertEquals(1, scan.filters().size());
        assertEquals(Operator.GT, scan.filters().getFirst().op());
    }

    @Test
    void shouldEmitCompoundIndexScanForEmptyQueryWithOneSortField() {
        // Behavior: An empty query with SORTBY status ASC and a compound index (status, age)
        // produces a PhysicalCompoundIndexScan on that index with no filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{}", "status");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_status_age", scan.index().name());
        assertTrue(scan.filters().isEmpty());
    }

    @Test
    void shouldKeepPhysicalTrueWhenSingleFieldIndexExistsOnSortField() {
        // Behavior: A single-field index on status and a compound index (status, age). An empty
        // query with SORTBY status ASC stays a PhysicalTrue.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_status", "status", BsonType.STRING, false));
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{}", "status");

        assertInstanceOf(PhysicalTrue.class, result);
    }

    @Test
    void shouldKeepPhysicalTrueWhenCompoundIndexHasMultiKeyField() {
        // Behavior: Compound index (tags, age) where tags is multi-key. An empty query with
        // SORTBY tags ASC stays a PhysicalTrue, because a multi-key index is not used for a scan
        // without filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_tags_age", List.of(
                TestIndexDefinitions.compoundField("tags", BsonType.STRING, true),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{}", "tags");

        assertInstanceOf(PhysicalTrue.class, result);
    }

    // Leading prefix range scans

    @Test
    void shouldEmitCompoundScanForSingleRangeOnFirstField() {
        // Behavior: Single range filter {a: {$gte: 20}} with compound(a,b) should produce
        // a compound index scan since it covers the leading prefix field.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$gte': 20 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.GTE, scan.filters().getFirst().op());
    }

    @Test
    void shouldEmitCompoundScanForRangeOnFirstFieldPlusResidual() {
        // Behavior: AND(a>5, b=2) with compound(a,b) should produce a compound scan for a>5
        // with b=2 as residual. Range on first field stops prefix walk, so only a is matched.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$gt': 5 }, 'b': 2 }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertEquals(2, and.children().size());
        assertInstanceOf(PhysicalCompoundIndexScan.class, and.children().get(0));
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) and.children().get(0);
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.GT, scan.filters().getFirst().op());
    }

    // Numeric Widening Tests

    @Test
    void shouldEmitCompoundIndexScanWhenInt32PredicateMatchesInt64Field() {
        // Behavior: INT32 query literals (1, 2) should match INT64 compound index fields via lossless widening
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT64, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT64, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals("b", scan.filters().get(1).selector());
    }

    @Test
    void shouldEmitCompoundIndexScanWhenMixedNumericPredicatesMatchCompoundFields() {
        // Behavior: INT32 query literal should widen to DOUBLE for the second compound field
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT64, false),
                TestIndexDefinitions.compoundField("b", BsonType.DOUBLE, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': 2 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
    }

    @Test
    void shouldNotEmitCompoundIndexScanWhenInt64PredicateMatchesDoubleField() {
        // Behavior: INT64 -> DOUBLE is lossy, compound index must NOT be selected
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.DOUBLE, false),
                TestIndexDefinitions.compoundField("b", BsonType.DOUBLE, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$numberLong': '42' }, 'b': 1.5 }");

        // 'a' field has INT64 predicate vs DOUBLE index, lossy, breaks compound prefix
        assertFalse(result instanceof PhysicalCompoundIndexScan);
    }

    @Test
    void shouldEmitCompoundIndexScanWhenInt32RangePredicateMatchesInt64Field() {
        // Behavior: INT32 range predicate ($gt) should match INT64 compound index field
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT64, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT64, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$gt': 10 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(2, scan.filters().size());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals(Operator.GT, scan.filters().get(1).op());
    }

    @Test
    void shouldEmitCompoundIndexScanWhenInt32RangeOnFirstFieldMatchesInt64() {
        // Behavior: INT32 range predicate ($gte) on the leading INT64 compound field should emit compound scan
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT64, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT64, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$gte': 10 } }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals(1, scan.filters().size());
        assertEquals("a", scan.filters().getFirst().selector());
        assertEquals(Operator.GTE, scan.filters().getFirst().op());
    }

    @Test
    void shouldNotEmitCompoundIndexScanWhenInt64PredicateMatchesDoubleSecondField() {
        // Behavior: INT64 predicate on second DOUBLE compound field is lossy; compound index must
        // NOT be selected even though first field matches
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT64, false),
                TestIndexDefinitions.compoundField("b", BsonType.DOUBLE, false)
        ), IndexStatus.WAITING));

        // field 'a': INT32 -> INT64 (valid), field 'b': INT64 -> DOUBLE (lossy)
        PhysicalNode result = planQuery("{ 'a': 1, 'b': { '$numberLong': '42' } }");

        assertFalse(result instanceof PhysicalCompoundIndexScan);
    }

    @Test
    void shouldEmitCompoundIndexScanPerValueForInWithEqOnNextField() {
        // Behavior: with a single-field index on a and a compound index on (a, b), the query
        // a $in [1, 2] AND b = 5 plans an OR of two compound scans on idx_ab, one per $in value,
        // each with a = value and b = 5 as index filters.
        createSingleFieldIndex(TestIndexDefinitions.singleField("idx_a", "a", BsonType.INT32, false));
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$in': [1, 2] }, 'b': 5 }");

        assertInstanceOf(PhysicalOr.class, result);
        PhysicalOr or = (PhysicalOr) result;
        assertEquals(2, or.children().size());
        for (PhysicalNode child : or.children()) {
            assertInstanceOf(PhysicalCompoundIndexScan.class, child);
            PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) child;
            assertEquals("idx_ab", scan.index().name());
            assertEquals(2, scan.filters().size());
            assertEquals("a", scan.filters().get(0).selector());
            assertEquals(Operator.EQ, scan.filters().get(0).op());
            assertEquals("b", scan.filters().get(1).selector());
            assertEquals(Operator.EQ, scan.filters().get(1).op());
        }
    }

    @Test
    void shouldEmitSingleCompoundIndexScanForSingleValueIn() {
        // Behavior: with a compound index on (a, b), the query a $in [1] AND b = 5 plans a single
        // compound scan on idx_ab with a = 1 and b = 5 as index filters.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$in': [1] }, 'b': 5 }");

        assertInstanceOf(PhysicalCompoundIndexScan.class, result);
        PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) result;
        assertEquals("idx_ab", scan.index().name());
        assertEquals(2, scan.filters().size());
        assertEquals("a", scan.filters().get(0).selector());
        assertEquals(Operator.EQ, scan.filters().get(0).op());
        assertEquals("b", scan.filters().get(1).selector());
        assertEquals(Operator.EQ, scan.filters().get(1).op());
    }

    @Test
    void shouldExpandOnlyFirstInWhenTwoFieldsUseIn() {
        // Behavior: with a compound index on (a, b), the query a $in [1, 2] AND b $in [5, 6] plans
        // an AND of two children. The first is an OR of two compound scans on idx_ab, each with
        // one EQ filter on a. The second is a full scan with the $in filter on b.
        createCompoundIndex(CompoundIndexDefinition.create("idx_ab", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalNode result = planQuery("{ 'a': { '$in': [1, 2] }, 'b': { '$in': [5, 6] } }");

        assertInstanceOf(PhysicalAnd.class, result);
        PhysicalAnd and = (PhysicalAnd) result;
        assertEquals(2, and.children().size());

        assertInstanceOf(PhysicalOr.class, and.children().get(0));
        PhysicalOr or = (PhysicalOr) and.children().get(0);
        assertEquals(2, or.children().size());
        for (PhysicalNode child : or.children()) {
            assertInstanceOf(PhysicalCompoundIndexScan.class, child);
            PhysicalCompoundIndexScan scan = (PhysicalCompoundIndexScan) child;
            assertEquals("idx_ab", scan.index().name());
            assertEquals(1, scan.filters().size());
            assertEquals("a", scan.filters().getFirst().selector());
            assertEquals(Operator.EQ, scan.filters().getFirst().op());
        }

        assertInstanceOf(PhysicalFullScan.class, and.children().get(1));
        PhysicalFullScan fullScan = (PhysicalFullScan) and.children().get(1);
        assertInstanceOf(PhysicalFilter.class, fullScan.node());
        PhysicalFilter filter = (PhysicalFilter) fullScan.node();
        assertEquals("b", filter.selector());
        assertEquals(Operator.IN, filter.op());
    }
}
