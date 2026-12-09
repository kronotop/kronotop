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

import com.kronotop.bucket.BucketService;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.bql.BqlParser;
import com.kronotop.bucket.bql.ParameterExtractor;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.IndexStatus;
import com.kronotop.bucket.index.NullPosition;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.bucket.index.TestIndexDefinitions;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PhysicalPlanValidatorTest extends BasePhysicalPlannerTest {

    private static Collation collation(String locale) {
        return Collation.create(locale, 3, null, null, null, null, null, null, null);
    }

    void planAndValidate(String bqlQuery, String sortByField, Collation collation) {
        List<SortField> sortBy = sortByField == null
                ? List.of()
                : List.of(new SortField(sortByField, SortDirection.ASC));
        planAndValidateWithSortBy(bqlQuery, sortBy, collation);
    }

    void planAndValidate(String bqlQuery, String sortByField) {
        planAndValidate(bqlQuery, sortByField, null);
    }

    void planAndValidateWithSortBy(String bqlQuery, List<SortField> sortBy) {
        planAndValidateWithSortBy(bqlQuery, sortBy, null);
    }

    // Plans the query the way a client query is planned: with bound parameters and SORTBY validation.
    void planAndValidateWithSortBy(String bqlQuery, List<SortField> sortBy, Collation collation) {
        BqlExpr expr = BqlParser.parse(bqlQuery);
        List<BqlValue> parameters = ParameterExtractor.extract(expr);
        BucketService bucketService = context.getService(BucketService.NAME);
        bucketService.getPlanner().plan(context, metadata, expr, parameters, false, 0, sortBy, collation);
    }

    void createCompoundIndex(CompoundIndexDefinition definition) {
        createIndexThenWaitForReadiness(definition);
        metadata = refreshBucketMetadata(TEST_NAMESPACE, TEST_BUCKET);
    }

    void createSingleFieldIndex(SingleFieldIndexDefinition definition) {
        createIndexThenWaitForReadiness(definition);
        metadata = refreshBucketMetadata(TEST_NAMESPACE, TEST_BUCKET);
    }

    // Pass cases

    @Test
    void shouldPassWhenNoSortByField() {
        // Behavior: No exception when sortByField is null, validation is skipped entirely.
        assertDoesNotThrow(() -> planAndValidate("{ 'category': 'bugs' }", null));
    }

    @Test
    void shouldPassWhenFullScanSortsByIdField() {
        // Behavior: FullScan provides natural ordering by _id, so SORTBY _id always passes.
        assertDoesNotThrow(() -> planAndValidate("{ 'category': 'bugs' }", "_id"));
    }

    @Test
    void shouldPassWhenIndexScanMatchesSortField() {
        // Behavior: IndexScan on a field provides natural ordering on that field.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        assertDoesNotThrow(() -> planAndValidate("{ 'age': { '$gte': 0 } }", "age"));
    }

    @Test
    void shouldPassWhenRangeScanMatchesSortField() {
        // Behavior: RangeScan on a field provides natural ordering on that field.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        assertDoesNotThrow(() -> planAndValidate("{ 'age': { '$gt': 0, '$lt': 100 } }", "age"));
    }

    @Test
    void shouldPassWhenCompoundIndexCoversSortFieldWithEqPrefix() {
        // Behavior: Compound index {category, priority} with EQ on category preserves
        // natural ordering of priority, SORTBY priority passes.
        createCompoundIndex(CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'category': 'bugs' }", "priority"));
    }

    @Test
    void shouldPassWhenCompoundIndexSortFieldIsLastWithAllEqPrefixes() {
        // Behavior: Compound index {a, b, c} with EQ on a and b preserves ordering of c.
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': 1, 'b': 2 }", "c"));
    }

    @Test
    void shouldPassWhenAndChildScanMatchesSortField() {
        // Behavior: An $and query passes when one child is a scan matching the sort field.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        assertDoesNotThrow(() -> planAndValidate(
                "{ '$and': [{ 'status': 'active' }, { 'age': { '$gte': 0 } }] }", "age"));
    }

    @Test
    void shouldPassWhenTrueNodeAndSortFieldIndexExists() {
        // Behavior: PhysicalTrue (from empty $and) passes when a sort-field index exists
        // because PipelineRewriter converts it to a RangeScan using that index.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        assertDoesNotThrow(() -> planAndValidate("{ '$and': [] }", "age"));
    }

    @Test
    void shouldRejectWhenPlanDoesNotUseSortFieldIndex() {
        // Behavior: A single-field index on priority and no index on category. The query
        // category = 'bugs' with SORTBY priority is rejected, because the plan is a full scan in
        // _id order. The hint names the compound index on (category, priority ASC).
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_priority", "priority", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "priority"));
        assertTrue(ex.getMessage().contains("SORTBY 'priority ASC'"));
        assertTrue(ex.getMessage().contains("create a compound index on (category, priority ASC)"));
    }

    @Test
    void shouldRejectWhenFullScanDoesNotProvideSortOrder() {
        // Behavior: A single-field index on score and no index on age. The query age > 20 with
        // SORTBY score is rejected, because the plan is a full scan in _id order. The query has no
        // EQ filter, so the hint names no index. It asks for a filter that scans the index on score.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_score", "score", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'age': { '$gt': 20 } }", "score"));
        assertTrue(ex.getMessage().contains("SORTBY 'score'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'score'"));
    }

    @Test
    void shouldRejectWhenOrNodeDoesNotProvideSortOrder() {
        // Behavior: PhysicalOr scans role and status indexes, neither provides ordering
        // on salary. The salary index exists but is not part of the plan. The hint asks for a
        // filter that scans the index on salary.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_role", "role", BsonType.STRING, false));
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_status", "status", BsonType.STRING, false));
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_salary", "salary", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ '$or': [{'role': 'admin'}, {'status': 'active'}] }", "salary"));
        assertTrue(ex.getMessage().contains("SORTBY 'salary'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'salary'"));
    }

    @Test
    void shouldRejectWhenCompoundIndexNotUsedAndSingleFieldIndexNotInPlan() {
        // Behavior: Compound index {age, score} is not used because the leading prefix (age)
        // is not filtered. The plan is a FullScan on score. A single-field index on age
        // exists but is not part of the execution plan, so SORTBY age is rejected. The hint asks
        // for a filter that scans the index on age.
        createCompoundIndex(CompoundIndexDefinition.create("idx_age_score", List.of(
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("score", BsonType.INT32, false)
        ), IndexStatus.WAITING));
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'score': { '$gt': 50 } }", "age"));
        assertTrue(ex.getMessage().contains("SORTBY 'age'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age'"));
    }

    // Reject without an index on the sort field

    @Test
    void shouldRejectFullScanWhenNoSortFieldIndex() {
        // Behavior: No index exists. The query category = 'bugs' with SORTBY priority is
        // rejected, and the hint names the compound index on (category, priority ASC).
        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "priority")
        );
        assertTrue(ex.getMessage().contains("create a compound index on (category, priority ASC)"));
    }

    @Test
    void shouldRejectIndexScanWhenSortFieldHasNoIndex() {
        // Behavior: A single-field index on category and no index on priority. The query
        // category = 'bugs' with SORTBY priority is rejected, and the hint names the compound
        // index on (category, priority ASC).
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_cat", "category", BsonType.STRING, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "priority")
        );
        assertTrue(ex.getMessage().contains("create a compound index on (category, priority ASC)"));
    }

    @Test
    void shouldRejectCompoundIndexWhenSortFieldNotInIndexAndNoSeparateIndex() {
        // Behavior: Compound index (a, b) and the query a = 1, b = 2. SORTBY score is rejected,
        // because score is not in the index. The hint names the compound index on
        // (a, b, score ASC).
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'a': 1, 'b': 2 }", "score")
        );
        assertTrue(ex.getMessage().contains("create a compound index on (a, b, score ASC)"));
    }

    @Test
    void shouldRejectOrNodeWhenNoSortFieldIndex() {
        // Behavior: Single-field indexes on role and status, no index on salary. An $or on
        // role and status with SORTBY salary is rejected. An index on salary alone would not
        // help, so the hint asks for a filter that scans the index on salary.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_role", "role", BsonType.STRING, false));
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_status", "status", BsonType.STRING, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ '$or': [{'role': 'admin'}, {'status': 'active'}] }", "salary")
        );
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'salary'"));
    }

    @Test
    void shouldRejectTrueNodeWhenNoSortFieldIndex() {
        // Behavior: PhysicalTrue (from empty $and) is rejected when no sort-field index exists.
        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ '$and': [] }", "x")
        );
        assertTrue(ex.getMessage().contains("create an index on 'x'"));
    }

    // Compound index prefix range edge cases

    @Test
    void shouldRejectThreeFieldCompoundWhenMiddleRangeAndNoSeparateIndex() {
        // Behavior: Compound index {a, b, c} with EQ on a, range on b, SORTBY c.
        // Range on b breaks ordering of c. The hint is to use an equality filter on b.
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'a': 1, 'b': { '$lt': 10 } }", "c")
        );
        assertTrue(ex.getMessage().contains("use an equality filter on 'b'"));
    }

    @Test
    void shouldRejectWhenNoSortFieldIndex() {
        // Behavior: No index exists. The query category = 'bugs' with SORTBY priority is
        // rejected with the message that a compound index is required.
        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "priority")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'priority ASC' requires a compound index that provides this ordering"));
    }

    @Test
    void shouldPassCompoundIndexWhenSortFieldMatchesEqPrefix() {
        // Behavior: Compound index {age, score} with EQ on age and SORTBY score.
        // EQ prefix preserves trailing-field ordering.
        createCompoundIndex(CompoundIndexDefinition.create("idx_age_score", List.of(
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("score", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'age': 25 }", "score"));
    }

    @Test
    void shouldPassWhenCompoundIndexSortFieldIsFirstField() {
        // Behavior: Compound index {a, b} with SORTBY a, sort field is the first field,
        // so there are no prefix fields to check. Ordering is always preserved.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': 1 }", "a"));
    }

    @Test
    void shouldRejectTwoFieldCompoundWhenFirstFieldHasRangeAndSortBySecond() {
        // Behavior: Compound index {a, b} with range on a and SORTBY b, range on the
        // first field breaks the ordering of the second field. The hint is to use an
        // equality filter on a.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'a': { '$gt': 5 } }", "b")
        );
        assertTrue(ex.getMessage().contains("use an equality filter on 'a'"));
    }

    @Test
    void shouldRejectWhenSortFieldInCompoundButLeadingPrefixNotFiltered() {
        // Behavior: Compound index {age, score} with filter only on score (second field)
        // and SORTBY age, planner cannot use the compound index without a filter on the
        // leading prefix, so plan falls back to FullScan. An index on age alone would not
        // help, so the hint asks for a filter that scans the index on age.
        createCompoundIndex(CompoundIndexDefinition.create("idx_age_score", List.of(
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("score", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'score': { '$gt': 50 } }", "age")
        );
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age'"));
    }

    // SORTBY with two fields

    @Test
    void shouldPassWhenCompoundIndexProvidesTwoSortFields() {
        // Behavior: Compound index (status, age), both ascending, and an empty query.
        // SORTBY status ASC, age ASC passes, because the index is in that order.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidateWithSortBy("{}", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC))));
    }

    @Test
    void shouldRejectTwoSortFieldsWithMixedDirections() {
        // Behavior: Compound index (status, age), both ascending, and an empty query.
        // SORTBY status ASC, age DESC is rejected, and the hint names a compound index with
        // these fields and directions.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidateWithSortBy("{}", List.of(
                        new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.DESC))));
        assertTrue(ex.getMessage().contains(
                "SORTBY 'status ASC, age DESC' requires a compound index that provides this ordering"));
        assertTrue(ex.getMessage().contains("create a compound index on (status ASC, age DESC)"));
    }

    @Test
    void shouldPassTwoSortFieldsWhenOrHasEqOnLeadingIndexField() {
        // Behavior: Compound index (status, age) and an $or query with two branches, each one an
        // EQ filter on status. SORTBY status ASC, age ASC passes, because the branches are read
        // in the order of their status values.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidateWithSortBy("{ '$or': [{'status': 'a'}, {'status': 'b'}] }", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC))));
    }

    @Test
    void shouldRejectSortByWhenOrBranchesHoldSecondFilter() {
        // Behavior: Compound index (status, age) and an $or query with two branches. Both branches
        // have status = 'active', and each has a different EQ value on age. SORTBY age is
        // rejected, and the hint asks for a filter that scans the index on age.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate(
                        "{ '$or': [{'status': 'active', 'age': 10}, {'status': 'active', 'age': 30}] }", "age")
        );
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age'"));
    }

    @Test
    void shouldPassSortByInFieldWhenEqIsOnLeadingIndexField() {
        // Behavior: Compound index (status, age) and the query status = 'active',
        // age $in [10, 30]. SORTBY age passes.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'status': 'active', 'age': { '$in': [10, 30] } }", "age"));
    }

    @Test
    void shouldRejectSortByWhenInIsOnPrefixFieldOfCompoundIndex() {
        // Behavior: Compound index (status, age) and the query status $in [a, b]. SORTBY age is
        // rejected, because no index returns the matching entries in age order. An index on age
        // alone would not help, so the hint asks for a filter that scans the index on age.
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'status': { '$in': ['a', 'b'] } }", "age")
        );
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age'"));
    }

    @Test
    void shouldRejectTwoSortFieldsWhenInFieldHasOnlySingleFieldIndex() {
        // Behavior: A single-field index on age, no compound index, and the query
        // age $in [10, 20]. SORTBY age ASC, name ASC is rejected, and the hint names a compound
        // index on (age ASC, name ASC).
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidateWithSortBy("{ 'age': { '$in': [10, 20] } }", List.of(
                        new SortField("age", SortDirection.ASC), new SortField("name", SortDirection.ASC))));
        assertTrue(ex.getMessage().contains(
                "SORTBY 'age ASC, name ASC' requires a compound index that provides this ordering"));
        assertTrue(ex.getMessage().contains("create a compound index on (age ASC, name ASC)"));
    }

    @Test
    void shouldRejectTwoSortFieldsWhenFilterFieldIsNotInCompoundIndex() {
        // Behavior: Compound index (status, age) and an EQ filter on city, which is not in the
        // index and has no index of its own. SORTBY status ASC, age ASC is rejected, and the hint
        // names a compound index on (city, status ASC, age ASC).
        createCompoundIndex(CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidateWithSortBy("{ 'city': 'Istanbul' }", List.of(
                        new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC))));
        assertTrue(ex.getMessage().contains(
                "SORTBY 'status ASC, age ASC' requires a compound index that provides this ordering"));
        assertTrue(ex.getMessage().contains("create a compound index on (city, status ASC, age ASC)"));
    }

    @Test
    void shouldRejectSortByWhenAndHasEmptyNinAndUnindexedFilter() {
        // Behavior: A single-field index on age and no index on city. A query with tags $nin [],
        // city = 'x' and SORTBY age is rejected with the hint for the compound index on
        // (city, age ASC), the same as the query without the empty $nin.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'tags': { '$nin': [] }, 'city': 'x' }", "age"));
        assertTrue(ex.getMessage().contains("create a compound index on (city, age ASC)"));
    }

    @Test
    void shouldRejectSortOnThirdFieldWhenSecondFieldHasNoFilter() {
        // Behavior: Compound index (a, b, c) with EQ on a and no filter on b. SORTBY c is
        // rejected, because the scan returns entries ordered by b first. The hint names the
        // compound index on (a, c ASC).
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'a': 1 }", "c"));
        assertTrue(ex.getMessage().contains("create a compound index on (a, c ASC)"));
    }

    // Compound index: prefix scans with residual filtering

    @Test
    void shouldPassWhenCompoundIndexAllEqFilters() {
        // Behavior: Compound index (a, b) with all EQ filters, no range on prefix,
        // no residual filtering needed.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': 1, 'b': 2 }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeOnLastFieldNoTrailing() {
        // Behavior: Compound index (a, b) with EQ on a and range on b, range is on
        // the last field, so there are no trailing fields to filter residually.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': 1, 'b': { '$gt': 5 } }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeNoResidualOnTrailingField() {
        // Behavior: Compound index (a, b) with range on a but no filter on b.
        // No residual on trailing field, just a prefix range scan.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': { '$gt': 5 } }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeOnFirstWithResidualEqOnSecond() {
        // Behavior: Compound index (a, b) with range on a and EQ on b, scan covers
        // only a, and b=2 becomes a residual filter. This is allowed unconditionally.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': { '$gt': 5 }, 'b': 2 }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeOnMiddleWithResidualOnLast() {
        // Behavior: Compound index (a, b, c) with EQ on a, range on b, EQ on c.
        // Scan covers (a, b) but c becomes residual after the range on b. Allowed.
        createCompoundIndex(CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': 1, 'b': { '$gt': 5 }, 'c': 3 }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeGteWithResidual() {
        // Behavior: $gte is also a range operator, residual detection applies but is allowed.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': { '$gte': 5 }, 'b': 2 }", null));
    }

    @Test
    void shouldPassWhenCompoundRangeLtWithResidual() {
        // Behavior: $lt is also a range operator, residual detection applies but is allowed.
        createCompoundIndex(CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING));

        assertDoesNotThrow(() -> planAndValidate("{ 'a': { '$lt': 10 }, 'b': 2 }", null));
    }

    // Collation mismatch with hasSortFieldIndex

    @Test
    void shouldRejectSortByWhenCollationMismatchOnStringIndex() {
        // Behavior: STRING index with collation "en" cannot provide sort ordering when
        // query specifies collation "tr", validation rejects with collation mismatch error.
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "name", collation("tr"))
        );
        assertTrue(ex.getMessage().contains("collation does not match the query collation"));
        assertTrue(ex.getMessage().contains("use a collation that matches the index"));
    }

    @Test
    void shouldRejectSortByWhenPlanDoesNotProvideOrderingDespiteCollationMatch() {
        // Behavior: Even though the name index has a matching collation, the plan for
        // {category: 'bugs'} is a FullScan on _id, it does not use the name index.
        // Validation rejects because the execution plan cannot provide sort ordering.
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "name", collation("en"))
        );
        assertTrue(ex.getMessage().contains("SORTBY 'name ASC'"));
        assertTrue(ex.getMessage().contains("create a compound index on (category, name ASC)"));
    }

    @Test
    void shouldRejectSortByWhenPlanDoesNotProvideOrderingWithNullCollation() {
        // Behavior: A null query collation does not bypass validation. The plan for
        // {category: 'bugs'} is a FullScan, the name index is not used regardless
        // of collation compatibility.
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "name", null)
        );
        assertTrue(ex.getMessage().contains("SORTBY 'name ASC'"));
        assertTrue(ex.getMessage().contains("create a compound index on (category, name ASC)"));
    }

    @Test
    void shouldRejectSortByWhenPlanDoesNotProvideOrderingOnNonStringIndex() {
        // Behavior: Even though INT32 indexes are unaffected by collation, the plan for
        // {category: 'bugs'} is a FullScan, the score index is not used for ordering.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_score", "score", BsonType.INT32, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "score", collation("tr"))
        );
        assertTrue(ex.getMessage().contains("SORTBY 'score ASC'"));
        assertTrue(ex.getMessage().contains("create a compound index on (category, score ASC)"));
    }

    @Test
    void shouldRejectSortByWhenStringIndexHasNullCollationButQueryHasCollation() {
        // Behavior: STRING index with binary ordering (null collation) cannot serve
        // locale-aware sort ordering, validation rejects with collation mismatch error.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_name", "name", BsonType.STRING, false));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ 'category': 'bugs' }", "name", collation("en"))
        );
        assertTrue(ex.getMessage().contains("collation does not match the query collation"));
        assertTrue(ex.getMessage().contains("use a collation that matches the index"));
    }

    // Collation mismatch with providesSortOrder(PhysicalTrue)

    @Test
    void shouldRejectTrueNodeSortByWhenCollationMismatch() {
        // Behavior: PhysicalTrue (empty $and) with collation-mismatched STRING index
        // cannot provide sort ordering, validation rejects with collation mismatch error.
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class,
                () -> planAndValidate("{ '$and': [] }", "name", collation("tr"))
        );
        assertTrue(ex.getMessage().contains("collation does not match the query collation"));
        assertTrue(ex.getMessage().contains("use a collation that matches the index"));
    }

    @Test
    void shouldPassTrueNodeSortByWhenCollationMatches() {
        // Behavior: PhysicalTrue with matching collation on STRING index, sort is valid.
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        assertDoesNotThrow(() -> planAndValidate("{ '$and': [] }", "name", collation("en")));
    }

    @Test
    void shouldPassTrueNodeSortByWithNullQueryCollation() {
        // Behavior: No query collation means any index is usable (backward compat).
        createSingleFieldIndex(SingleFieldIndexDefinition.create(
                "idx_name", "name", BsonType.STRING, SortDirection.ASC, NullPosition.FIRST, false, IndexStatus.WAITING, collation("en")));

        assertDoesNotThrow(() -> planAndValidate("{ '$and': [] }", "name", null));
    }

    @Test
    void shouldPassTrueNodeSortByOnNonStringIndexWithCollation() {
        // Behavior: Non-string (INT32) index is unaffected by query collation in PhysicalTrue path.
        createSingleFieldIndex(TestIndexDefinitions.singleField(
                "idx_age", "age", BsonType.INT32, false));

        assertDoesNotThrow(() -> planAndValidate("{ '$and': [] }", "age", collation("tr")));
    }
}
