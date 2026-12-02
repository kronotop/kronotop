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

import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.IndexStatus;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.TestIndexDefinitions;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs two queries with the same shape and different values, so the second query uses the plan
 * that the first query cached.
 */
class CachedPlanValuesTest extends BasePipelineTest {

    @Test
    void shouldMatchEachFieldItsOwnValueAfterEqualValues() {
        // Behavior: The plan cache is on and no field is indexed. The query a = 5, b = 5 runs
        // first, with the same value for both fields. The query a = 1, b = 2 has the same shape
        // and runs next. It returns only the document with a = 1 and b = 2, not the document
        // with a = 1 and b = 1.
        final String BUCKET = "test-cached-plan-equal-values";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 2}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 1, 'b': 1}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 5, 'b': 5}")
        ));

        runQueryOnBucket(metadata, "{'a': 5, 'b': 5}");
        List<String> actualResult = runQueryOnBucket(metadata, "{'a': 1, 'b': 2}");

        assertEquals(List.of("{\"a\": 1, \"b\": 2}"), actualResult);
    }

    @Test
    void shouldMatchEachSizeAfterEqualSizes() {
        // Behavior: The plan cache is on. The query x $size 2, y $size 2 runs first, with the
        // same size for both arrays. The query x $size 1, y $size 3 has the same shape and runs
        // next. It returns only the document whose x has one element and whose y has three.
        final String BUCKET = "test-cached-plan-equal-sizes";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'x': [1], 'y': [1, 2, 3]}"),
                BSONUtil.jsonToDocumentThenBytes("{'x': [1], 'y': [1]}"),
                BSONUtil.jsonToDocumentThenBytes("{'x': [1, 2], 'y': [1, 2]}")
        ));

        runQueryOnBucket(metadata, "{'x': {'$size': 2}, 'y': {'$size': 2}}");
        List<String> actualResult = runQueryOnBucket(metadata, "{'x': {'$size': 1}, 'y': {'$size': 3}}");

        assertEquals(List.of("{\"x\": [1], \"y\": [1, 2, 3]}"), actualResult);
    }

    @Test
    void shouldKeepEveryBoundAfterOtherBoundOrder() {
        // Behavior: A single-field index on age and the plan cache on. The query age > 5,
        // age > 10, age < 20 runs first. The same query with the two lower bounds swapped has
        // the same shape and runs next. Both return only the document with age 15, not the one
        // with age 7.
        final String BUCKET = "test-cached-plan-two-lower-bounds";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'age': 7}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 15}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 25}")
        ));

        List<String> firstResult = runQueryOnBucket(metadata,
                "{'$and': [{'age': {'$gt': 5}}, {'age': {'$gt': 10}}, {'age': {'$lt': 20}}]}");
        List<String> secondResult = runQueryOnBucket(metadata,
                "{'$and': [{'age': {'$gt': 10}}, {'age': {'$gt': 5}}, {'age': {'$lt': 20}}]}");

        assertEquals(List.of("{\"age\": 15}"), firstResult);
        assertEquals(List.of("{\"age\": 15}"), secondResult);
    }

    @Test
    void shouldCheckEveryFilterOnCompoundIndexField() {
        // Behavior: A compound index on (a, b) and the plan cache on. The query a = 5, a = 7,
        // b = 1 runs first and returns nothing, because a cannot have two values. The query
        // a = 5, a = 5, b = 1 has the same shape and runs next. It returns the document with
        // a = 5 and b = 1.
        final String BUCKET = "test-cached-plan-compound-index-field";

        CompoundIndexDefinition compoundIndex = CompoundIndexDefinition.create("idx_a_b", List.of(
                TestIndexDefinitions.compoundField("a", BsonType.INT32, false),
                TestIndexDefinitions.compoundField("b", BsonType.INT32, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIndex});
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'a': 5, 'b': 1}"),
                BSONUtil.jsonToDocumentThenBytes("{'a': 7, 'b': 1}")
        ));

        List<String> firstResult = runQueryOnBucket(metadata, "{'$and': [{'a': 5}, {'a': 7}, {'b': 1}]}");
        List<String> secondResult = runQueryOnBucket(metadata, "{'$and': [{'a': 5}, {'a': 5}, {'b': 1}]}");

        assertEquals(List.of(), firstResult);
        assertEquals(List.of("{\"a\": 5, \"b\": 1}"), secondResult);
    }

    @Test
    void shouldExcludeEveryNinValueAfterRepeatedValues() {
        // Behavior: The plan cache is on. The query role $nin ['admin', 'admin', 'editor'] runs
        // first, with one value repeated. The query role $nin ['x', 'y', 'z'] has the same shape
        // and runs next. It excludes all three roles and returns only the documents with the
        // roles 'w' and 'admin'.
        final String BUCKET = "test-cached-plan-repeated-nin-values";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'role': 'x'}"),
                BSONUtil.jsonToDocumentThenBytes("{'role': 'y'}"),
                BSONUtil.jsonToDocumentThenBytes("{'role': 'z'}"),
                BSONUtil.jsonToDocumentThenBytes("{'role': 'w'}"),
                BSONUtil.jsonToDocumentThenBytes("{'role': 'admin'}")
        ));

        runQueryOnBucket(metadata, "{'role': {'$nin': ['admin', 'admin', 'editor']}}");
        List<String> actualResult = runQueryOnBucket(metadata, "{'role': {'$nin': ['x', 'y', 'z']}}");

        assertEquals(List.of("{\"role\": \"w\"}", "{\"role\": \"admin\"}"), actualResult);
    }

    @Test
    void shouldReturnMatchesAfterContradiction() {
        // Behavior: The plan cache is on. The query age = 5 and age = 7 runs first and matches
        // nothing, because one field cannot have two values. The query age = 5 and age = 5 has
        // the same shape and runs next. It returns the document with age 5.
        final String BUCKET = "test-cached-plan-contradiction";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'age': 5}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 7}")
        ));

        runQueryOnBucket(metadata, "{'$and': [{'age': 5}, {'age': 7}]}");
        List<String> actualResult = runQueryOnBucket(metadata, "{'$and': [{'age': 5}, {'age': 5}]}");

        assertEquals(List.of("{\"age\": 5}"), actualResult);
    }
}
