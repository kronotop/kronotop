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

package com.kronotop.bucket.pipeline;

import com.apple.foundationdb.Transaction;
import com.kronotop.TestUtil;
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.CompoundIndexField;
import com.kronotop.bucket.index.IndexStatistics;
import com.kronotop.bucket.index.IndexStatus;
import com.kronotop.bucket.index.NullPosition;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.TestIndexDefinitions;
import com.kronotop.bucket.index.statistics.Histogram;
import com.kronotop.bucket.planner.physical.PhysicalPlanValidationException;
import org.bson.BsonDocument;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for index-based SORTBY functionality.
 * SORTBY requires a supporting index, single field or compound.
 */
class SortByIntegrationTest extends BasePipelineTest {

    // SORTBY with Single Field Index

    @Test
    void shouldSortByIndexedFieldAscending() {
        final String BUCKET = "test-sortby-indexed-asc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$gte': 0}}");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Bob\", \"age\": 20}",
                "{\"name\": \"Charlie\", \"age\": 30}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age ASC");
    }

    @Test
    void shouldSortByIndexedFieldDescending() {
        final String BUCKET = "test-sortby-indexed-desc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$gte': 0}}");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Bob\", \"age\": 20}",
                "{\"name\": \"Alice\", \"age\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age DESC");
    }

    // SORTBY Index Preference

    @Test
    void shouldPreferSortByIndexOverMoreSelectiveIndex() {
        final String BUCKET = "test-sortby-index-preference";

        SingleFieldIndexDefinition statusIndex = TestIndexDefinitions.singleField("status-idx", "status", BsonType.STRING, false);
        SingleFieldIndexDefinition createdAtIndex = TestIndexDefinitions.singleField("created-idx", "createdAt", BsonType.INT64, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, statusIndex, createdAtIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'status': 'active', 'createdAt': {\"$numberLong\": \"3\"}}"),
                BSONUtil.jsonToDocumentThenBytes("{'status': 'active', 'createdAt': {\"$numberLong\": \"1\"}}"),
                BSONUtil.jsonToDocumentThenBytes("{'status': 'active', 'createdAt': {\"$numberLong\": \"2\"}}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata,
                "{'status': 'active', 'createdAt': {'$gte': {\"$numberLong\": \"0\"}}}",
                "createdAt");

        assertInstanceOf(IndexScanNode.class, planWithParams.plan(), "Root should be IndexScanNode");
        IndexScanNode scanNode = (IndexScanNode) planWithParams.plan();
        assertEquals("createdAt", scanNode.getIndexDefinition().selector(),
                "Should prefer createdAt index because it matches SORTBY field");

        QueryOptions options = QueryOptions.builder()
                .sortBy("createdAt", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"status\": \"active\", \"createdAt\": 1}",
                "{\"status\": \"active\", \"createdAt\": 2}",
                "{\"status\": \"active\", \"createdAt\": 3}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by createdAt ASC");
    }

    // SORTBY with Compound Indexes

    @Test
    void shouldSortByCompoundIndexFieldAscending() {
        // Behavior: SORTBY on a compound index field with ASC direction returns documents sorted
        // by that field in ascending order when the compound index is used.
        final String BUCKET = "test-sortby-compound-asc";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_name_age", List.of(
                TestIndexDefinitions.compoundField("name", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'name': 'Alice', 'age': {'$gte': 0}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Alice\", \"age\": 20}",
                "{\"name\": \"Alice\", \"age\": 30}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age ASC via compound index");
    }

    @Test
    void shouldSortByCompoundIndexFieldDescending() {
        // Behavior: SORTBY on a compound index field with DESC direction returns documents sorted
        // by that field in descending order via reverse compound index scan.
        final String BUCKET = "test-sortby-compound-desc";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_name_age", List.of(
                TestIndexDefinitions.compoundField("name", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'name': 'Alice', 'age': {'$gte': 0}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 30}",
                "{\"name\": \"Alice\", \"age\": 20}",
                "{\"name\": \"Alice\", \"age\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age DESC via reverse compound index scan");
    }

    @Test
    void shouldSortByCompoundIndexFieldDescendingWithPagination() {
        // Behavior: SORTBY DESC on a compound index field with BATCH correctly paginates across
        // multiple batches in descending order.
        final String BUCKET = "test-sortby-compound-desc-pagination";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_name_age", List.of(
                TestIndexDefinitions.compoundField("name", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 21}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 22}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 23}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 24}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 22}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata,
                "{'name': 'Alice', 'age': {'$gte': 20, '$lte': 24}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.DESC)
                .batch(2)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            while (true) {
                List<ByteBuffer> results = readExecutor.execute(tr, ctx);
                if (results.isEmpty()) {
                    break;
                }
                for (ByteBuffer buffer : results) {
                    actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
                }
            }
        }

        assertEquals(5, actualResult.size(), "Should return all 5 Alice docs");
        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 24}",
                "{\"name\": \"Alice\", \"age\": 23}",
                "{\"name\": \"Alice\", \"age\": 22}",
                "{\"name\": \"Alice\", \"age\": 21}",
                "{\"name\": \"Alice\", \"age\": 20}"
        );
        assertEquals(expectedResult, actualResult, "Results should be paginated in descending age order");
    }

    @Test
    void shouldSortByCompoundIndexFieldWithThreeFieldIndex() {
        // Behavior: SORTBY on the range field of a three-field compound index returns documents
        // sorted by that field when the first two fields are EQ-filtered.
        final String BUCKET = "test-sortby-compound-three-field";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_abc", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("c", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 2, 'c': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 2, 'c': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 2, 'c': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 2, 'c': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 3, 'c': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata,
                "{'a': 1, 'b': 2, 'c': {'$gte': 10, '$lte': 40}}", "c");
        QueryOptions options = QueryOptions.builder()
                .sortBy("c", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"a\": 1, \"b\": 2, \"c\": 40}",
                "{\"a\": 1, \"b\": 2, \"c\": 30}",
                "{\"a\": 1, \"b\": 2, \"c\": 20}",
                "{\"a\": 1, \"b\": 2, \"c\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by c DESC via three-field compound index");
    }

    // Sort-aware single-filter compound index selection

    @Test
    void shouldSortBySingleFilterWithCompoundIndexAscending() {
        // Behavior: A single EQ filter with SORTBY on the next compound index field returns
        // documents sorted by that field in ascending order via compound index scan.
        final String BUCKET = "test-sortby-single-filter-compound-asc";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'category': 'bugs'}", "priority");
        QueryOptions options = QueryOptions.builder()
                .sortBy("priority", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"priority\": 10}",
                "{\"category\": \"bugs\", \"priority\": 20}",
                "{\"category\": \"bugs\", \"priority\": 30}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by priority ASC via compound index");
    }

    @Test
    void shouldSortBySingleFilterWithCompoundIndexDescending() {
        // Behavior: A single EQ filter with SORTBY DESC on the next compound index field returns
        // documents sorted by that field in descending order via reverse compound index scan.
        final String BUCKET = "test-sortby-single-filter-compound-desc";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 20}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'category': 'bugs'}", "priority");
        QueryOptions options = QueryOptions.builder()
                .sortBy("priority", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"priority\": 30}",
                "{\"category\": \"bugs\", \"priority\": 20}",
                "{\"category\": \"bugs\", \"priority\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by priority DESC via reverse compound index scan");
    }

    @Test
    void shouldSortBySingleFilterWithCompoundIndexDescendingWithBatch() {
        // Behavior: A single EQ filter with SORTBY DESC and BATCH 1 returns only the document
        // with the highest value for the sort field.
        final String BUCKET = "test-sortby-single-filter-compound-desc-batch";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 50}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 30}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'category': 'bugs'}", "priority");
        QueryOptions options = QueryOptions.builder()
                .sortBy("priority", SortDirection.DESC)
                .batch(1)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        assertEquals(1, actualResult.size(), "Should return exactly 1 document");
        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"priority\": 50}"
        );
        assertEquals(expectedResult, actualResult, "Should return the document with highest priority");
    }

    @Test
    void shouldSortBySingleFilterWithCompoundIndexDescendingWithPagination() {
        // Behavior: A single EQ filter with SORTBY DESC and BATCH correctly paginates across
        // multiple batches in descending order.
        final String BUCKET = "test-sortby-single-filter-compound-desc-pagination";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 50}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 30}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'category': 'bugs'}", "priority");
        QueryOptions options = QueryOptions.builder()
                .sortBy("priority", SortDirection.DESC)
                .batch(2)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            while (true) {
                List<ByteBuffer> results = readExecutor.execute(tr, ctx);
                if (results.isEmpty()) {
                    break;
                }
                for (ByteBuffer buffer : results) {
                    actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
                }
            }
        }

        assertEquals(5, actualResult.size(), "Should return all 5 docs");
        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"priority\": 50}",
                "{\"category\": \"bugs\", \"priority\": 40}",
                "{\"category\": \"bugs\", \"priority\": 30}",
                "{\"category\": \"bugs\", \"priority\": 20}",
                "{\"category\": \"bugs\", \"priority\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be paginated in descending priority order");
    }

    @Test
    void shouldSortByThirdFieldWithMultipleEqPrefix() {
        // Behavior: Two EQ prefix fields with SORTBY on the third compound index field return
        // documents sorted by that field in descending order.
        final String BUCKET = "test-sortby-multi-eq-prefix-desc";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_cat_stat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'status': 'open', 'priority': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'status': 'open', 'priority': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'status': 'open', 'priority': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'status': 'closed', 'priority': 99}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata,
                "{'category': 'bugs', 'status': 'open'}", "priority");
        QueryOptions options = QueryOptions.builder()
                .sortBy("priority", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"status\": \"open\", \"priority\": 30}",
                "{\"category\": \"bugs\", \"status\": \"open\", \"priority\": 20}",
                "{\"category\": \"bugs\", \"status\": \"open\", \"priority\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by priority DESC with multi-EQ prefix");
    }

    @Test
    void shouldSelectCorrectCompoundIndexForSortBy() {
        // Behavior: When two compound indexes share the same prefix field but differ in the
        // second field, the planner selects the compound index whose next field matches sortByField.
        final String BUCKET = "test-sortby-select-correct-compound";

        CompoundIndexDefinition compoundIdx1 = CompoundIndexDefinition.create("idx_cat_pri", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("priority", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        CompoundIndexDefinition compoundIdx2 = CompoundIndexDefinition.create("idx_cat_ts", List.of(
                TestIndexDefinitions.compoundField("category", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("created_at", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx1, compoundIdx2});

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 1, 'created_at': 300}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 3, 'created_at': 100}"),
                BSONUtil.jsonToDocumentThenBytes("{'category': 'bugs', 'priority': 2, 'created_at': 200}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'category': 'bugs'}", "created_at");
        QueryOptions options = QueryOptions.builder()
                .sortBy("created_at", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"category\": \"bugs\", \"priority\": 1, \"created_at\": 300}",
                "{\"category\": \"bugs\", \"priority\": 2, \"created_at\": 200}",
                "{\"category\": \"bugs\", \"priority\": 3, \"created_at\": 100}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by created_at DESC via correct compound index");
    }

    // SORTBY with $ne

    @Test
    void shouldSortByWithNeAscending() {
        // Behavior: $ne with SORTBY on the same indexed field produces globally sorted results.
        // The index scan iterates in order and skips the excluded value via residual NE predicate.
        final String BUCKET = "test-sortby-ne-asc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Diana', 'age': 40}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$ne': 20}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Diana\", \"age\": 40}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age ASC, excluding $ne value");
    }

    @Test
    void shouldRejectSortByWithNeOnDifferentField() {
        // Behavior: $ne on field X with SORTBY on field Y is rejected because the index scan
        // on X does not provide ordering on Y.
        final String BUCKET = "test-sortby-ne-different-field-rejected";

        SingleFieldIndexDefinition nameIndex = TestIndexDefinitions.singleField("name-idx", "name", BsonType.STRING, false);
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, nameIndex, ageIndex);

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class, () ->
                createPlanWithParams(metadata, "{'name': {'$ne': 'Alice'}}", "age")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'age'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age', or equality filters on the other "
                + "fields with a compound index that ends with 'age'"));
    }

    // SORTBY with $nin

    @Test
    void shouldSortByWithNinAscending() {
        // Behavior: $nin with SORTBY produces globally sorted results via the same index.
        // PhysicalAnd([IndexScan(NE, val1), IndexScan(NE, val2)]) collapses to a single
        // index scan with residual NE predicate, preserving age index ordering.
        final String BUCKET = "test-sortby-nin-asc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Diana', 'age': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Eve', 'age': 50}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$nin': [20, 40]}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Eve\", \"age\": 50}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age ASC, excluding $nin values");
    }

    @Test
    void shouldSortByWithNinDescending() {
        // Behavior: $nin with SORTBY DESC produces globally sorted results in descending order.
        final String BUCKET = "test-sortby-nin-desc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Diana', 'age': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Eve', 'age': 50}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$nin': [20, 40]}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Eve\", \"age\": 50}",
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Alice\", \"age\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age DESC, excluding $nin values");
    }

    // SORTBY with $in

    @Test
    void shouldSortByWithInAscending() {
        // Behavior: $in with SORTBY on the same indexed field produces globally sorted results
        // by executing EQ scans sequentially in value order via OrderedConcatNode.
        final String BUCKET = "test-sortby-in-asc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Diana', 'age': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Eve', 'age': 50}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$in': [30, 10, 50]}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Eve\", \"age\": 50}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age ASC regardless of $in array order");
    }

    @Test
    void shouldSortByWithInWhenCachedPlanGetsOtherValues() {
        // Behavior: A single-field index on age and the plan cache on. The query age $in [10, 20]
        // with SORTBY age ASC runs first and its plan is cached. The query age $in [50, 30] with
        // the same SORTBY has the same shape, so it uses the cached plan. It returns the document
        // with age 30 before the document with age 50.
        final String BUCKET = "test-sortby-in-cached-plan";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'name': 'Alice', 'age': 10}",
                "{'name': 'Bob', 'age': 20}",
                "{'name': 'Charlie', 'age': 30}",
                "{'name': 'Diana', 'age': 40}",
                "{'name': 'Eve', 'age': 50}");
        List<SortField> ageAsc = List.of(new SortField("age", SortDirection.ASC));

        List<String> firstResult = queryWithSortBy(metadata, "{'age': {'$in': [10, 20]}}", ageAsc, 10);
        List<String> secondResult = queryWithSortBy(metadata, "{'age': {'$in': [50, 30]}}", ageAsc, 10);

        assertEquals(List.of(
                "{\"name\": \"Alice\", \"age\": 10}",
                "{\"name\": \"Bob\", \"age\": 20}"
        ), firstResult);
        assertEquals(List.of(
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Eve\", \"age\": 50}"
        ), secondResult);
    }

    @Test
    void shouldReturnEachDocumentOnceForRepeatedInValuesWithSortBy() {
        // Behavior: A single-field index on age. The query age $in [5, 5] with SORTBY age ASC
        // repeats one value. It returns the document with age 5 once, not twice.
        final String BUCKET = "test-sortby-in-repeated-values";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'name': 'Alice', 'age': 5}",
                "{'name': 'Bob', 'age': 7}");

        List<String> actualResult = queryWithSortBy(metadata, "{'age': {'$in': [5, 5]}}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of("{\"name\": \"Alice\", \"age\": 5}"), actualResult);
    }

    @Test
    void shouldSortByWithInDescending() {
        // Behavior: $in with SORTBY DESC on the same indexed field produces globally sorted
        // results in descending order.
        final String BUCKET = "test-sortby-in-desc";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'age': 20}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Charlie', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Diana', 'age': 40}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Eve', 'age': 50}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$in': [30, 10, 50]}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.DESC)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Eve\", \"age\": 50}",
                "{\"name\": \"Charlie\", \"age\": 30}",
                "{\"name\": \"Alice\", \"age\": 10}"
        );
        assertEquals(expectedResult, actualResult, "Results should be sorted by age DESC");
    }

    @Test
    void shouldSortByWithInAndPagination() {
        // Behavior: $in + SORTBY correctly paginates across EQ value boundaries.
        final String BUCKET = "test-sortby-in-pagination";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'A1', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'A2', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'A3', 'age': 10}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'B1', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'B2', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'B3', 'age': 30}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'C1', 'age': 50}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'C2', 'age': 50}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'C3', 'age': 50}")
        );
        insertDocumentsAndGetObjectIds(BUCKET, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$in': [10, 30, 50]}}", "age");
        QueryOptions options = QueryOptions.builder()
                .sortBy("age", SortDirection.ASC)
                .batch(2)
                .build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            while (true) {
                List<ByteBuffer> results = readExecutor.execute(tr, ctx);
                if (results.isEmpty()) {
                    break;
                }
                for (ByteBuffer buffer : results) {
                    actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
                }
            }
        }

        assertEquals(9, actualResult.size(), "Should return all 9 documents");
        // Verify global sort order: all age=10 first, then age=30, then age=50
        for (int i = 0; i < 3; i++) {
            assertTrue(actualResult.get(i).contains("\"age\": 10"), "First 3 should be age=10");
        }
        for (int i = 3; i < 6; i++) {
            assertTrue(actualResult.get(i).contains("\"age\": 30"), "Next 3 should be age=30");
        }
        for (int i = 6; i < 9; i++) {
            assertTrue(actualResult.get(i).contains("\"age\": 50"), "Last 3 should be age=50");
        }
    }

    @Test
    void shouldRejectSortByWithNinOnDifferentField() {
        // Behavior: $nin on field X with SORTBY on field Y is rejected because the index scan
        // on X does not provide ordering on Y.
        final String BUCKET = "test-sortby-nin-different-field-rejected";

        SingleFieldIndexDefinition nameIndex = TestIndexDefinitions.singleField("name-idx", "name", BsonType.STRING, false);
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, nameIndex, ageIndex);

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class, () ->
                createPlanWithParams(metadata, "{'name': {'$nin': ['Alice', 'Bob']}}", "age")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'age'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age', or equality filters on the other "
                + "fields with a compound index that ends with 'age'"));
    }

    // SORTBY Validation

    @Test
    void shouldRejectSortByWithNor() {
        // Behavior: $nor + SORTBY is rejected at planning time because the execution plan
        // cannot guarantee global ordering without scanning the entire index.
        final String BUCKET = "test-sortby-nor-rejected";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class, () ->
                createPlanWithParams(metadata, "{'$nor': [{'age': 10}, {'age': 30}]}", "age")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'age'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age', or equality filters on the other "
                + "fields with a compound index that ends with 'age'"));
    }

    @Test
    void shouldRejectSortByWithInOnDifferentField() {
        // Behavior: $in on field X with SORTBY on field Y is rejected because PhysicalOr
        // children scan X, not Y.
        final String BUCKET = "test-sortby-in-different-field-rejected";

        SingleFieldIndexDefinition nameIndex = TestIndexDefinitions.singleField("name-idx", "name", BsonType.STRING, false);
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, nameIndex, ageIndex);

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class, () ->
                createPlanWithParams(metadata, "{'name': {'$in': ['Alice', 'Bob']}}", "age")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'age'"));
        assertTrue(ex.getMessage().contains("use a filter that scans the index on 'age', or equality filters on the other "
                + "fields with a compound index that ends with 'age'"));
    }

    @Test
    void shouldRejectSortByOnNonIndexedFieldWithoutCompoundIndex() {
        // Behavior: SORTBY on a field without a supporting index is rejected at planning time
        // with an actionable error message, instead of silently returning wrong results.
        final String BUCKET = "test-sortby-no-compound-rejected";

        createBucket(BUCKET);
        BucketMetadata metadata = getBucketMetadata(BUCKET);

        PhysicalPlanValidationException ex = assertThrows(PhysicalPlanValidationException.class, () ->
                createPlanWithParams(metadata, "{'category': 'bugs'}", "sequence")
        );
        assertTrue(ex.getMessage().contains("SORTBY 'sequence"));
        assertTrue(ex.getMessage().contains("Hint:"));
    }

    @Test
    void shouldSortByFieldWhenAnotherIndexLooksMoreSelective() {
        // Behavior: Single-field indexes on score and age, with statistics that make the score
        // filter look more selective than the age filter. A query with score > 90, age > 10 and
        // SORTBY age ASC returns the matching documents ordered by age.
        final String BUCKET = "test-sortby-other-index-more-selective";

        SingleFieldIndexDefinition scoreIndex = TestIndexDefinitions.singleField("score-idx", "score", BsonType.INT32, false);
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, scoreIndex, ageIndex);
        insertJson(BUCKET,
                "{'score': 91, 'age': 40}",
                "{'score': 95, 'age': 20}",
                "{'score': 99, 'age': 30}",
                "{'score': 50, 'age': 25}",
                "{'score': 97, 'age': 5}");

        // The estimate is 100 documents for score > 90 and 900 for age > 10.
        Histogram histogram = SelectivityEstimatorTest.buildHistogramWithRange(1, 100);
        metadata.singleFieldIndexes().updateStatistics(Map.of(
                scoreIndex.id(), new IndexStatistics(1000, histogram),
                ageIndex.id(), new IndexStatistics(1000, histogram)));

        List<String> actualResult = queryWithSortBy(metadata, "{'score': {'$gt': 90}, 'age': {'$gt': 10}}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"score\": 95, \"age\": 20}",
                "{\"score\": 99, \"age\": 30}",
                "{\"score\": 91, \"age\": 40}"
        ), actualResult);
    }

    @Test
    void shouldSortByIdWhenAndHasFullScanAndIndexScan() {
        // Behavior: A single-field index on score and no index on city. A query with city = 'x',
        // score > 90 and SORTBY _id ASC returns the matching documents ordered by _id, which is
        // the order they were inserted in.
        final String BUCKET = "test-sortby-id-full-scan-and-index-scan";

        SingleFieldIndexDefinition scoreIndex = TestIndexDefinitions.singleField("score-idx", "score", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, scoreIndex);
        insertJson(BUCKET,
                "{'city': 'x', 'score': 99}",
                "{'city': 'x', 'score': 91}",
                "{'city': 'y', 'score': 95}",
                "{'city': 'x', 'score': 95}",
                "{'city': 'x', 'score': 50}");

        List<String> actualResult = queryWithSortBy(metadata, "{'city': 'x', 'score': {'$gt': 90}}",
                List.of(new SortField("_id", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"city\": \"x\", \"score\": 99}",
                "{\"city\": \"x\", \"score\": 91}",
                "{\"city\": \"x\", \"score\": 95}"
        ), actualResult);
    }

    @Test
    void shouldSortByIdWhenAndHasInFilterAndFullScan() {
        // Behavior: A single-field index on role and no index on city. A query with
        // role $in ['a', 'b'], city = 'x', SORTBY _id ASC and BATCH 2 returns the matching
        // documents over several batches, ordered by _id, which is the order they were inserted in.
        final String BUCKET = "test-sortby-id-in-filter-and-full-scan";

        SingleFieldIndexDefinition roleIndex = TestIndexDefinitions.singleField("role-idx", "role", BsonType.STRING, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, roleIndex);
        insertJson(BUCKET,
                "{'role': 'a', 'city': 'x', 'seq': 1}",
                "{'role': 'a', 'city': 'x', 'seq': 2}",
                "{'role': 'a', 'city': 'x', 'seq': 3}",
                "{'role': 'b', 'city': 'x', 'seq': 4}",
                "{'role': 'c', 'city': 'x', 'seq': 5}",
                "{'role': 'a', 'city': 'y', 'seq': 6}");

        List<String> actualResult = queryWithSortBy(metadata, "{'role': {'$in': ['a', 'b']}, 'city': 'x'}",
                List.of(new SortField("_id", SortDirection.ASC)), 2);

        assertEquals(List.of(
                "{\"role\": \"a\", \"city\": \"x\", \"seq\": 1}",
                "{\"role\": \"a\", \"city\": \"x\", \"seq\": 2}",
                "{\"role\": \"a\", \"city\": \"x\", \"seq\": 3}",
                "{\"role\": \"b\", \"city\": \"x\", \"seq\": 4}"
        ), actualResult);
    }

    @Test
    void shouldSortByIdWhenAndHasFullScanAndCompoundIndexScan() {
        // Behavior: Compound index (status, age) and no index on city. A query with status = 'a',
        // age > 5, city = 'x' and SORTBY _id ASC returns the matching documents ordered by _id,
        // which is the order they were inserted in.
        final String BUCKET = "test-sortby-id-full-scan-and-compound-scan";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'a', 'age': 9, 'city': 'x'}",
                "{'status': 'a', 'age': 7, 'city': 'x'}",
                "{'status': 'a', 'age': 8, 'city': 'y'}",
                "{'status': 'a', 'age': 6, 'city': 'x'}",
                "{'status': 'a', 'age': 3, 'city': 'x'}");

        List<String> actualResult = queryWithSortBy(metadata, "{'status': 'a', 'age': {'$gt': 5}, 'city': 'x'}",
                List.of(new SortField("_id", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 9, \"city\": \"x\"}",
                "{\"status\": \"a\", \"age\": 7, \"city\": \"x\"}",
                "{\"status\": \"a\", \"age\": 6, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldSortByFieldWhenAndHasInFilterOnSortFieldAndFullScan() {
        // Behavior: A single-field index on age and no index on city. A query with
        // age $in [30, 10, 20], city = 'x' and SORTBY age ASC returns the matching documents
        // ordered by age.
        final String BUCKET = "test-sortby-in-on-sort-field-and-full-scan";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'age': 30, 'city': 'x'}",
                "{'age': 10, 'city': 'x'}",
                "{'age': 20, 'city': 'y'}",
                "{'age': 20, 'city': 'x'}",
                "{'age': 40, 'city': 'x'}");

        List<String> actualResult = queryWithSortBy(metadata, "{'age': {'$in': [30, 10, 20]}, 'city': 'x'}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"age\": 10, \"city\": \"x\"}",
                "{\"age\": 20, \"city\": \"x\"}",
                "{\"age\": 30, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldSortByFieldWhenAndHasInFilterAndRangeOnSortField() {
        // Behavior: A single-field index on age and no index on city. A query with
        // age $in [30, 10, 20], age > 15, city = 'x' and SORTBY age ASC returns the matching
        // documents ordered by age.
        final String BUCKET = "test-sortby-in-and-range-on-sort-field";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'age': 30, 'city': 'x'}",
                "{'age': 10, 'city': 'x'}",
                "{'age': 20, 'city': 'y'}",
                "{'age': 20, 'city': 'x'}",
                "{'age': 40, 'city': 'x'}");

        List<String> actualResult = queryWithSortBy(metadata,
                "{'$and': [{'age': {'$in': [30, 10, 20]}}, {'age': {'$gt': 15}}, {'city': 'x'}]}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"age\": 20, \"city\": \"x\"}",
                "{\"age\": 30, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldKeepIndexFilterInsideNorWhenSortingById() {
        // Behavior: A single-field index on age and no index on name or city. A query with
        // name = 'a', $nor of (city = 'x' and age > 15) and SORTBY _id ASC returns the documents
        // with name 'a' that are not both in city 'x' and older than 15, in insertion order.
        final String BUCKET = "test-sortby-id-nor-with-index-filter";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'name': 'a', 'city': 'x', 'age': 10}",
                "{'name': 'a', 'city': 'x', 'age': 20}",
                "{'name': 'a', 'city': 'y', 'age': 20}",
                "{'name': 'b', 'city': 'y', 'age': 20}");

        List<String> actualResult = queryWithSortBy(metadata,
                "{'name': 'a', '$nor': [{'city': 'x', 'age': {'$gt': 15}}]}",
                List.of(new SortField("_id", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"name\": \"a\", \"city\": \"x\", \"age\": 10}",
                "{\"name\": \"a\", \"city\": \"y\", \"age\": 20}"
        ), actualResult);
    }

    @Test
    void shouldKeepUnindexedFilterInsideNorWhenInIsOnSortField() {
        // Behavior: A single-field index on age and no index on city. A query with age >= 0,
        // $nor of (age $in [10, 20] and city = 'x') and SORTBY age ASC returns the documents
        // that are not both in city 'x' and aged 10 or 20, ordered by age.
        final String BUCKET = "test-sortby-nor-with-in-on-sort-field";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertJson(BUCKET,
                "{'age': 10, 'city': 'x'}",
                "{'age': 10, 'city': 'y'}",
                "{'age': 30, 'city': 'x'}",
                "{'age': 20, 'city': 'x'}");

        List<String> actualResult = queryWithSortBy(metadata,
                "{'$and': [{'age': {'$gte': 0}}, {'$nor': [{'age': {'$in': [10, 20]}, 'city': 'x'}]}]}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"age\": 10, \"city\": \"y\"}",
                "{\"age\": 30, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldSortByIdWhenQueryIsNor() {
        // Behavior: No index besides _id. A query with $nor of (city = 'x') and SORTBY _id ASC
        // is accepted and returns the documents that are not in city 'x', in insertion order.
        final String BUCKET = "test-sortby-id-with-nor";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);
        insertJson(BUCKET,
                "{'name': 'a', 'city': 'y'}",
                "{'name': 'b', 'city': 'x'}",
                "{'name': 'c', 'city': 'y'}");

        List<String> actualResult = queryWithSortBy(metadata, "{'$nor': [{'city': 'x'}]}",
                List.of(new SortField("_id", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"name\": \"a\", \"city\": \"y\"}",
                "{\"name\": \"c\", \"city\": \"y\"}"
        ), actualResult);
    }

    @Test
    void shouldAcceptSortByWhenQueryMatchesNothing() {
        // Behavior: A single-field index on age. A query with tags $in [] matches nothing, so
        // with SORTBY age ASC it is accepted and has a null plan instead of a SORTBY error.
        final String BUCKET = "test-sortby-with-empty-in";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        PlanWithParams planWithParams = createPlanWithSortBy(metadata, "{'tags': {'$in': []}}",
                List.of(new SortField("age", SortDirection.ASC)));

        assertNull(planWithParams.plan());
    }

    @Test
    void shouldSortByFieldWhenTwoIndexedEqFiltersIntersect() {
        // Behavior: Single-field indexes on name and on age. A query with name = 'john',
        // age = 25 and SORTBY age ASC is accepted and returns the matching document.
        final String BUCKET = "test-sortby-with-index-intersection";

        SingleFieldIndexDefinition nameIndex = TestIndexDefinitions.singleField("name-idx", "name", BsonType.STRING, false);
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, nameIndex, ageIndex);
        insertJson(BUCKET,
                "{'name': 'john', 'age': 30}",
                "{'name': 'john', 'age': 25}",
                "{'name': 'mary', 'age': 25}");

        List<String> actualResult = queryWithSortBy(metadata, "{'name': 'john', 'age': 25}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of("{\"name\": \"john\", \"age\": 25}"), actualResult);
    }

    @Test
    void shouldSortByArrayFieldWhenElemMatchUsesItsMultiKeyIndex() {
        // Behavior: A multi-key index on scores. Four documents whose scores arrays hold one
        // element each: 9, 6, 3 and 7. A query with scores $elemMatch > 5 and SORTBY scores ASC
        // is accepted and returns the documents with 6, 7 and 9, in that order.
        final String BUCKET = "test-sortby-elemmatch-multikey";

        SingleFieldIndexDefinition scoresIndex = TestIndexDefinitions.singleField("scores-idx", "scores", BsonType.INT32, true);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, scoresIndex);
        insertJson(BUCKET,
                "{'scores': [9]}",
                "{'scores': [6]}",
                "{'scores': [3]}",
                "{'scores': [7]}");

        List<String> actualResult = queryWithSortBy(metadata, "{'scores': {'$elemMatch': {'$gt': 5}}}",
                List.of(new SortField("scores", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"scores\": [6]}",
                "{\"scores\": [7]}",
                "{\"scores\": [9]}"
        ), actualResult);
    }

    // SORTBY with two fields

    private static final List<SortField> STATUS_ASC_AGE_ASC = List.of(
            new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.ASC));

    @Test
    void shouldSortByInFieldWhenInAndEqUseCompoundIndex() {
        // Behavior: A single-field index on age and a compound index on (age, city). A query with
        // age $in [30, 10, 20], city = 'x' and SORTBY age ASC returns the matching documents
        // ordered by age.
        final String BUCKET = "test-sortby-in-and-eq-on-compound-index";

        BucketMetadata metadata = createAgeAndAgeCityIndexes(BUCKET);
        insertAgeCityDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'age': {'$in': [30, 10, 20]}, 'city': 'x'}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"age\": 10, \"city\": \"x\"}",
                "{\"age\": 20, \"city\": \"x\"}",
                "{\"age\": 30, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldSortByInFieldDescendingWhenInAndEqUseCompoundIndex() {
        // Behavior: A single-field index on age and a compound index on (age, city). A query with
        // age $in [30, 10, 20], city = 'x' and SORTBY age DESC returns the matching documents
        // in descending age order.
        final String BUCKET = "test-sortby-in-and-eq-on-compound-index-desc";

        BucketMetadata metadata = createAgeAndAgeCityIndexes(BUCKET);
        insertAgeCityDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'age': {'$in': [30, 10, 20]}, 'city': 'x'}",
                List.of(new SortField("age", SortDirection.DESC)), 10);

        assertEquals(List.of(
                "{\"age\": 30, \"city\": \"x\"}",
                "{\"age\": 20, \"city\": \"x\"}",
                "{\"age\": 10, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWhenOrHasEqOnLeadingIndexField() {
        // Behavior: Compound index (status, age). An $or query with the branches status = 'b' and
        // status = 'a' and SORTBY status ASC, age ASC returns the documents of status 'a' ordered
        // by age, then the documents of status 'b' ordered by age.
        final String BUCKET = "test-sortby-two-fields-or-on-leading-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'$or': [{'status': 'b'}, {'status': 'a'}]}",
                STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}",
                "{\"status\": \"b\", \"age\": 5}",
                "{\"status\": \"b\", \"age\": 15}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWhenInIsOnLeadingIndexField() {
        // Behavior: Compound index (status, age). The query status $in [b, a] with
        // SORTBY status ASC, age ASC returns the documents of status 'a' ordered by age, then the
        // documents of status 'b' ordered by age.
        final String BUCKET = "test-sortby-two-fields-in-on-leading-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$in': ['b', 'a']}}",
                STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}",
                "{\"status\": \"b\", \"age\": 5}",
                "{\"status\": \"b\", \"age\": 15}"
        ), actualResult);
    }

    @Test
    void shouldSortByEqFieldThenInFieldOnCompoundIndex() {
        // Behavior: Compound index (status, age). The query status = 'a', age $in [30, 10, 20]
        // with SORTBY status ASC, age ASC returns the matching documents ordered by age.
        final String BUCKET = "test-sortby-eq-field-then-in-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': 'a', 'age': {'$in': [30, 10, 20]}}",
                STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}"
        ), actualResult);
    }

    @Test
    void shouldSortByEqFieldWhenInIsOnNextIndexField() {
        // Behavior: Compound index (status, age). The query status = 'a', age $in [30, 10] with
        // SORTBY status ASC is accepted and returns the two matching documents.
        final String BUCKET = "test-sortby-eq-field-in-on-next-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': 'a', 'age': {'$in': [30, 10]}}",
                List.of(new SortField("status", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"a\", \"age\": 30}"
        ), actualResult);
    }

    @Test
    void shouldSortByRangeFieldWhenInIsOnLeadingIndexField() {
        // Behavior: A single-field index on age and a compound index (status, age). The query
        // status $in [a, b], age > 5 with SORTBY age ASC returns the matching documents ordered
        // by age.
        final String BUCKET = "test-sortby-range-field-in-on-leading-field";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{ageIndex}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$in': ['a', 'b']}, 'age': {'$gt': 5}}",
                List.of(new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"b\", \"age\": 15}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWhenInFieldHasSingleFieldIndex() {
        // Behavior: A single-field index on status and a compound index (status, age). The query
        // status $in [b, a] with SORTBY status ASC, age ASC returns the documents of status 'a'
        // ordered by age, then the documents of status 'b' ordered by age.
        final String BUCKET = "test-sortby-two-fields-in-field-single-index";

        SingleFieldIndexDefinition statusIndex = TestIndexDefinitions.singleField("status-idx", "status", BsonType.STRING, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{statusIndex}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$in': ['b', 'a']}}",
                STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}",
                "{\"status\": \"b\", \"age\": 5}",
                "{\"status\": \"b\", \"age\": 15}"
        ), actualResult);
    }

    @Test
    void shouldSortByNextFieldWhenInIsOnLeadingIndexField() {
        // Behavior: Compound index (status, age). The query status $in [a, b] with
        // SORTBY age ASC, read in batches of 2, returns the documents of both status values
        // ordered by age.
        final String BUCKET = "test-sortby-next-field-in-on-leading-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$in': ['a', 'b']}}",
                List.of(new SortField("age", SortDirection.ASC)), 2);

        assertEquals(List.of(
                "{\"status\": \"b\", \"age\": 5}",
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"b\", \"age\": 15}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}"
        ), actualResult);
    }

    @Test
    void shouldSortByNextFieldDescendingWhenInIsOnLeadingIndexField() {
        // Behavior: Compound index (status, age). The query status $in [a, b] with
        // SORTBY age DESC, read in batches of 2, returns the documents of both status values
        // in descending age order.
        final String BUCKET = "test-sortby-next-field-desc-in-on-leading-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$in': ['a', 'b']}}",
                List.of(new SortField("age", SortDirection.DESC)), 2);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 30}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"b\", \"age\": 15}",
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"b\", \"age\": 5}"
        ), actualResult);
    }

    @Test
    void shouldSortByNextFieldWhenInIsOnLeadingIndexFieldAndFilterIsOnUnindexedField() {
        // Behavior: Compound index (status, age) and no index on city. Status a has ages
        // 10, 20, 30, 40 and status b has ages 5, 15, 25, 35. Ages 5, 10 and 25 are in city y,
        // the others in city x. The plan for status $in [a, b], city = 'x' with SORTBY age ASC
        // is an ordered merge with a city filter on top. Read in batches of 2, the query
        // returns the city x documents of a and b in age order.
        final String BUCKET = "test-sortby-next-field-in-on-leading-field-unindexed-filter";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'a', 'age': 10, 'city': 'y'}",
                "{'status': 'a', 'age': 20, 'city': 'x'}",
                "{'status': 'a', 'age': 30, 'city': 'x'}",
                "{'status': 'a', 'age': 40, 'city': 'x'}",
                "{'status': 'b', 'age': 5, 'city': 'y'}",
                "{'status': 'b', 'age': 15, 'city': 'x'}",
                "{'status': 'b', 'age': 25, 'city': 'y'}",
                "{'status': 'b', 'age': 35, 'city': 'x'}",
                "{'status': 'c', 'age': 1, 'city': 'x'}");

        String query = "{'status': {'$in': ['a', 'b']}, 'city': 'x'}";
        List<SortField> ageAsc = List.of(new SortField("age", SortDirection.ASC));
        PipelineNode plan = createPlanWithSortBy(metadata, query, ageAsc).plan();
        assertInstanceOf(OrderedMergeNode.class, plan);
        assertInstanceOf(TransformWithResidualPredicateNode.class, plan.next());

        List<String> actualResult = queryWithSortBy(metadata, query, ageAsc, 2);

        assertEquals(List.of(
                "{\"status\": \"b\", \"age\": 15, \"city\": \"x\"}",
                "{\"status\": \"a\", \"age\": 20, \"city\": \"x\"}",
                "{\"status\": \"a\", \"age\": 30, \"city\": \"x\"}",
                "{\"status\": \"b\", \"age\": 35, \"city\": \"x\"}",
                "{\"status\": \"a\", \"age\": 40, \"city\": \"x\"}"
        ), actualResult);
    }

    @Test
    void shouldReturnEachDocumentOnceForRepeatedInValuesWithSortByNextField() {
        // Behavior: Compound index (status, age). The query status $in [a, a, b, c] with
        // SORTBY age ASC repeats the value a and plans an ordered merge. Read in batches of 2,
        // it returns each document of a, b and c once, in age order.
        final String BUCKET = "test-sortby-next-field-in-repeated-values";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertStatusAgeDocuments(BUCKET);

        String query = "{'status': {'$in': ['a', 'a', 'b', 'c']}}";
        List<SortField> ageAsc = List.of(new SortField("age", SortDirection.ASC));
        assertInstanceOf(OrderedMergeNode.class, createPlanWithSortBy(metadata, query, ageAsc).plan());

        List<String> actualResult = queryWithSortBy(metadata, query, ageAsc, 2);

        assertEquals(List.of(
                "{\"status\": \"c\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 5}",
                "{\"status\": \"a\", \"age\": 10}",
                "{\"status\": \"b\", \"age\": 15}",
                "{\"status\": \"a\", \"age\": 20}",
                "{\"status\": \"a\", \"age\": 30}"
        ), actualResult);
    }

    @Test
    void shouldSortLargeBucketByNextFieldAscendingWithInAndUnindexedFilter() {
        // Behavior: Compound index (status, age) and no index on city. The bucket has 2500
        // documents with status a, 250 with b, 25 with c and 10 with d. Ages are random between
        // 0 and 500, and one document in 50 is in city x. The query status $in [a, b, c],
        // city = 'x' with SORTBY age ASC plans an ordered merge. Read in batches of 10, it
        // returns every city x document of the three status values once, in age order.
        assertLargeBucketSortedByAge("test-sortby-large-bucket-next-field-asc", SortDirection.ASC);
    }

    @Test
    void shouldSortLargeBucketByNextFieldDescendingWithInAndUnindexedFilter() {
        // Behavior: Compound index (status, age) and no index on city. The bucket has 2500
        // documents with status a, 250 with b, 25 with c and 10 with d. Ages are random between
        // 0 and 500, and one document in 50 is in city x. The query status $in [a, b, c],
        // city = 'x' with SORTBY age DESC plans an ordered merge. Read in batches of 10, it
        // returns every city x document of the three status values once, in descending age order.
        assertLargeBucketSortedByAge("test-sortby-large-bucket-next-field-desc", SortDirection.DESC);
    }

    // Fills the bucket, runs status $in [a, b, c] and city = 'x' with SORTBY age in the given
    // direction, and compares the result with the documents that the test generated.
    private void assertLargeBucketSortedByAge(String bucket, SortDirection direction) {
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(bucket,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});

        List<String> statuses = new ArrayList<>();
        statuses.addAll(Collections.nCopies(2500, "a"));
        statuses.addAll(Collections.nCopies(250, "b"));
        statuses.addAll(Collections.nCopies(25, "c"));
        statuses.addAll(Collections.nCopies(10, "d"));
        Random random = new Random(42);
        Collections.shuffle(statuses, random);

        // n is unique and increases with each document, so expected stays in ascending order
        List<Integer> expected = new ArrayList<>();
        List<String> chunk = new ArrayList<>();
        for (int n = 0; n < statuses.size(); n++) {
            String status = statuses.get(n);
            String city = n % 50 == 0 ? "x" : "y";
            chunk.add(String.format("{'n': %d, 'status': '%s', 'age': %d, 'city': '%s'}",
                    n, status, random.nextInt(501), city));
            if (!status.equals("d") && city.equals("x")) {
                expected.add(n);
            }
            if (chunk.size() == 500 || n == statuses.size() - 1) {
                insertJson(bucket, chunk.toArray(new String[0]));
                chunk.clear();
            }
        }

        String query = "{'status': {'$in': ['a', 'b', 'c']}, 'city': 'x'}";
        List<SortField> sortBy = List.of(new SortField("age", direction));
        assertInstanceOf(OrderedMergeNode.class, createPlanWithSortBy(metadata, query, sortBy).plan());

        List<Integer> actual = new ArrayList<>();
        List<Integer> ages = new ArrayList<>();
        for (String json : queryWithSortBy(metadata, query, sortBy, 10)) {
            BsonDocument document = BsonDocument.parse(json);
            actual.add(document.getInt32("n").getValue());
            ages.add(document.getInt32("age").getValue());
        }

        assertEquals(actual.size(), new HashSet<>(actual).size(), "No document is returned twice");

        List<Integer> sortedActual = new ArrayList<>(actual);
        Collections.sort(sortedActual);
        assertEquals(expected, sortedActual);

        List<Integer> sortedAges = new ArrayList<>(ages);
        sortedAges.sort(direction == SortDirection.ASC ? Comparator.naturalOrder() : Comparator.reverseOrder());
        assertEquals(sortedAges, ages);
    }

    private void insertStatusAgeDocuments(String bucket) {
        insertJson(bucket,
                "{'status': 'b', 'age': 15}",
                "{'status': 'a', 'age': 30}",
                "{'status': 'a', 'age': 10}",
                "{'status': 'c', 'age': 1}",
                "{'status': 'b', 'age': 5}",
                "{'status': 'a', 'age': 20}");
    }

    private BucketMetadata createAgeAndAgeCityIndexes(String bucket) {
        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        CompoundIndexDefinition ageCityIndex = CompoundIndexDefinition.create("idx_age_city", List.of(
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("city", BsonType.STRING, false)
        ), IndexStatus.WAITING);
        return createIndexesAndLoadBucketMetadata(bucket,
                new SingleFieldIndexDefinition[]{ageIndex}, new CompoundIndexDefinition[]{ageCityIndex});
    }

    private void insertAgeCityDocuments(String bucket) {
        insertJson(bucket,
                "{'age': 30, 'city': 'x'}",
                "{'age': 10, 'city': 'x'}",
                "{'age': 20, 'city': 'y'}",
                "{'age': 20, 'city': 'x'}",
                "{'age': 40, 'city': 'x'}");
    }

    private static CompoundIndexDefinition statusAgeIndex() {
        return CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING);
    }

    private static CompoundIndexDefinition statusAscAgeDescIndex() {
        return CompoundIndexDefinition.create("idx_status_age", List.of(
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                new CompoundIndexField("age", BsonType.INT32, SortDirection.DESC, NullPosition.FIRST, false)
        ), IndexStatus.WAITING);
    }

    private void insertJson(String bucket, String... documents) {
        List<byte[]> encoded = new ArrayList<>();
        for (String document : documents) {
            encoded.add(BSONUtil.jsonToDocumentThenBytes(document));
        }
        insertDocumentsAndGetObjectIds(bucket, encoded);
    }

    private List<String> queryWithSortBy(BucketMetadata metadata, String query, List<SortField> sortBy, int batch) {
        PlanWithParams planWithParams = createPlanWithSortBy(metadata, query, sortBy);
        QueryOptions.Builder builder = QueryOptions.builder().batch(batch);
        for (SortField sortField : sortBy) {
            builder.sortBy(sortField.field(), sortField.direction());
        }
        QueryContext ctx = new QueryContext(getSession(), metadata, builder.build(), planWithParams.plan(), planWithParams.parameters());

        List<String> documents = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            while (true) {
                List<ByteBuffer> results = readExecutor.execute(tr, ctx);
                if (results.isEmpty()) {
                    break;
                }
                for (ByteBuffer buffer : results) {
                    documents.add(TestUtil.bsonToJsonWithoutId(buffer));
                }
            }
        }
        return documents;
    }

    @Test
    void shouldSortByFirstFieldOfCompoundIndexWithEmptyQuery() {
        // Behavior: Compound index (status, age), both ascending. An empty query with
        // SORTBY status DESC reads the index backward and returns the documents ordered by
        // status descending.
        final String BUCKET = "test-sortby-first-compound-field-empty-query";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'b', 'age': 1}",
                "{'status': 'c', 'age': 1}",
                "{'status': 'a', 'age': 1}");

        List<String> actualResult = queryWithSortBy(metadata, "{}",
                List.of(new SortField("status", SortDirection.DESC)), 10);

        assertEquals(List.of(
                "{\"status\": \"c\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 1}",
                "{\"status\": \"a\", \"age\": 1}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWithRangeFilterOnFirstField() {
        // Behavior: A single-field index on status and a compound index (status, age). A query
        // with status > 'a' and SORTBY status ASC, age ASC returns only the documents with status
        // above 'a', ordered by status, then by age.
        final String BUCKET = "test-sortby-two-fields-range-filter";

        SingleFieldIndexDefinition statusIndex = TestIndexDefinitions.singleField("status-idx", "status", BsonType.STRING, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{statusIndex}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'c', 'age': 1}",
                "{'status': 'b', 'age': 2}",
                "{'status': 'a', 'age': 1}",
                "{'status': 'b', 'age': 1}");

        List<String> actualResult = queryWithSortBy(metadata, "{'status': {'$gt': 'a'}}", STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"b\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 2}",
                "{\"status\": \"c\", \"age\": 1}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWhenAndHasInFilter() {
        // Behavior: Compound index (status, age) and a single-field index on city. A query with
        // status = 'a', city $in ['x', 'y'] and SORTBY status ASC, age ASC scans the compound
        // index and returns the matching documents ordered by age.
        final String BUCKET = "test-sortby-two-fields-and-in-filter";

        SingleFieldIndexDefinition cityIndex = TestIndexDefinitions.singleField("city-idx", "city", BsonType.STRING, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{cityIndex}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'a', 'city': 'x', 'age': 3}",
                "{'status': 'a', 'city': 'y', 'age': 1}",
                "{'status': 'a', 'city': 'z', 'age': 0}",
                "{'status': 'b', 'city': 'x', 'age': 5}",
                "{'status': 'a', 'city': 'x', 'age': 2}");

        String query = "{'status': 'a', 'city': {'$in': ['x', 'y']}}";
        PipelineNode plan = createPlanWithSortBy(metadata, query, STATUS_ASC_AGE_ASC).plan();
        assertInstanceOf(CompoundIndexScanNode.class, plan);
        assertEquals("idx_status_age", ((CompoundIndexScanNode) plan).indexDefinition().name());

        List<String> actualResult = queryWithSortBy(metadata, query, STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"city\": \"y\", \"age\": 1}",
                "{\"status\": \"a\", \"city\": \"x\", \"age\": 2}",
                "{\"status\": \"a\", \"city\": \"x\", \"age\": 3}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsForward() {
        // Behavior: Compound index (status, age), both ascending. An empty query with
        // SORTBY status ASC, age ASC returns the documents ordered by status, then by age.
        final String BUCKET = "test-sortby-two-fields-forward";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'b', 'age': 2}",
                "{'status': 'a', 'age': 3}",
                "{'status': 'a', 'age': 1}",
                "{'status': 'b', 'age': 1}");

        List<String> actualResult = queryWithSortBy(metadata, "{}", STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 1}",
                "{\"status\": \"a\", \"age\": 3}",
                "{\"status\": \"b\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 2}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsReverse() {
        // Behavior: Compound index (status, age), both ascending. An empty query with
        // SORTBY status DESC, age DESC reads the index backward and returns the documents
        // ordered by status descending, then by age descending.
        final String BUCKET = "test-sortby-two-fields-reverse";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'b', 'age': 2}",
                "{'status': 'a', 'age': 3}",
                "{'status': 'a', 'age': 1}",
                "{'status': 'b', 'age': 1}");

        List<String> actualResult = queryWithSortBy(metadata, "{}", List.of(
                new SortField("status", SortDirection.DESC), new SortField("age", SortDirection.DESC)), 10);

        assertEquals(List.of(
                "{\"status\": \"b\", \"age\": 2}",
                "{\"status\": \"b\", \"age\": 1}",
                "{\"status\": \"a\", \"age\": 3}",
                "{\"status\": \"a\", \"age\": 1}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWithPagination() {
        // Behavior: Compound index (status ASC, age DESC). An empty query with
        // SORTBY status ASC, age DESC and BATCH 2 returns all documents over several batches,
        // ordered by status ascending, then by age descending.
        final String BUCKET = "test-sortby-two-fields-pagination";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAscAgeDescIndex()});
        insertJson(BUCKET,
                "{'status': 'b', 'age': 2}",
                "{'status': 'a', 'age': 3}",
                "{'status': 'a', 'age': 1}",
                "{'status': 'b', 'age': 1}",
                "{'status': 'a', 'age': 2}");

        List<String> actualResult = queryWithSortBy(metadata, "{}", List.of(
                new SortField("status", SortDirection.ASC), new SortField("age", SortDirection.DESC)), 2);

        assertEquals(List.of(
                "{\"status\": \"a\", \"age\": 3}",
                "{\"status\": \"a\", \"age\": 2}",
                "{\"status\": \"a\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 2}",
                "{\"status\": \"b\", \"age\": 1}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsReverseOnIndexWithDescField() {
        // Behavior: Compound index (status ASC, age DESC). An empty query with
        // SORTBY status DESC, age ASC reads the index backward and returns the documents
        // ordered by status descending, then by age ascending.
        final String BUCKET = "test-sortby-two-fields-reverse-desc-field";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{statusAscAgeDescIndex()});
        insertJson(BUCKET,
                "{'status': 'b', 'age': 2}",
                "{'status': 'a', 'age': 3}",
                "{'status': 'a', 'age': 1}",
                "{'status': 'b', 'age': 1}",
                "{'status': 'a', 'age': 2}");

        List<String> actualResult = queryWithSortBy(metadata, "{}", List.of(
                new SortField("status", SortDirection.DESC), new SortField("age", SortDirection.ASC)), 10);

        assertEquals(List.of(
                "{\"status\": \"b\", \"age\": 1}",
                "{\"status\": \"b\", \"age\": 2}",
                "{\"status\": \"a\", \"age\": 1}",
                "{\"status\": \"a\", \"age\": 2}",
                "{\"status\": \"a\", \"age\": 3}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWithEqPrefix() {
        // Behavior: Compound index (city, status, age) and an EQ filter on city.
        // SORTBY status ASC, age ASC returns only the documents of that city, ordered by status,
        // then by age.
        final String BUCKET = "test-sortby-two-fields-eq-prefix";

        CompoundIndexDefinition compoundIdx = CompoundIndexDefinition.create("idx_city_status_age", List.of(
                TestIndexDefinitions.compoundField("city", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("status", BsonType.STRING, false),
                TestIndexDefinitions.compoundField("age", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIdx});
        insertJson(BUCKET,
                "{'city': 'x', 'status': 'b', 'age': 1}",
                "{'city': 'x', 'status': 'a', 'age': 2}",
                "{'city': 'y', 'status': 'a', 'age': 0}",
                "{'city': 'x', 'status': 'a', 'age': 1}");

        List<String> actualResult = queryWithSortBy(metadata, "{'city': 'x'}", STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"city\": \"x\", \"status\": \"a\", \"age\": 1}",
                "{\"city\": \"x\", \"status\": \"a\", \"age\": 2}",
                "{\"city\": \"x\", \"status\": \"b\", \"age\": 1}"
        ), actualResult);
    }

    @Test
    void shouldSortByTwoFieldsWhenAndHasAnotherIndexScan() {
        // Behavior: Compound index (status, age) and a single-field index on city. A query with
        // EQ filters on status and city and SORTBY status ASC, age ASC scans the compound index,
        // filters by city, and returns the matching documents ordered by age.
        final String BUCKET = "test-sortby-two-fields-and-other-index";

        SingleFieldIndexDefinition cityIndex = TestIndexDefinitions.singleField("city-idx", "city", BsonType.STRING, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{cityIndex}, new CompoundIndexDefinition[]{statusAgeIndex()});
        insertJson(BUCKET,
                "{'status': 'a', 'city': 'x', 'age': 3}",
                "{'status': 'a', 'city': 'x', 'age': 1}",
                "{'status': 'a', 'city': 'y', 'age': 0}",
                "{'status': 'b', 'city': 'x', 'age': 5}",
                "{'status': 'a', 'city': 'x', 'age': 2}");

        List<String> actualResult = queryWithSortBy(metadata, "{'status': 'a', 'city': 'x'}", STATUS_ASC_AGE_ASC, 10);

        assertEquals(List.of(
                "{\"status\": \"a\", \"city\": \"x\", \"age\": 1}",
                "{\"status\": \"a\", \"city\": \"x\", \"age\": 2}",
                "{\"status\": \"a\", \"city\": \"x\", \"age\": 3}"
        ), actualResult);
    }
}
