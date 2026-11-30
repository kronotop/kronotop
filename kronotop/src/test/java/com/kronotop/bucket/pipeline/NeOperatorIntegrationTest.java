/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.kronotop.bucket.pipeline;

import com.apple.foundationdb.Transaction;
import com.kronotop.TestUtil;
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.TestIndexDefinitions;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NeOperatorIntegrationTest extends BasePipelineTest {
    @Test
    void shouldExcludeArrayWithNullElementWhenQueryingNotNull() {
        // Behavior: Without an index, {'tags': {'$ne': null}} returns the document with tags
        // [1, 2] and the one with an empty tags array. It does not return the document whose tags
        // array has a null element, the document with null tags or the document without tags.
        final String TEST_BUCKET_NAME = "test-bucket-ne-null-array-fullscan";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Alice', 'tags': [1, null]}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Bob', 'tags': [1, 2]}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Carol', 'tags': null}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Dave'}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Eve', 'tags': []}")
        );
        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'tags': {'$ne': null}}");
        assertInstanceOf(FullScanNode.class, planWithParams.plan());
        QueryContext ctx = new QueryContext(getSession(), metadata, QueryOptions.builder().build(), planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"name\": \"Bob\", \"tags\": [1, 2]}",
                "{\"name\": \"Eve\", \"tags\": []}"
        );
        assertEquals(expectedResult, actualResult);
    }

    @Test
    void shouldHandleFullScanNodeWithNullValuesNe() {
        final String TEST_BUCKET_NAME = "test-bucket-fullscan-null-ne";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Frank'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': null, 'name': 'Donald'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 20, 'name': 'John'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 23, 'name': 'Alice'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 25, 'name': 'George'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 35, 'name': 'Claire'}")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$ne': null}}");
        assertInstanceOf(FullScanNode.class, planWithParams.plan());
        QueryOptions config = QueryOptions.builder().build();
        QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"age\": 20, \"name\": \"John\"}",
                "{\"age\": 23, \"name\": \"Alice\"}",
                "{\"age\": 25, \"name\": \"George\"}",
                "{\"age\": 35, \"name\": \"Claire\"}");
        assertEquals(expectedResult, actualResult);
    }

    @Test
    void shouldHandleIndexScanNodeWithNullValuesNe() {
        final String TEST_BUCKET_NAME = "test-bucket-indexscan-null-ne";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-index", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME, ageIndex);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Frank'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': null, 'name': 'Donald'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 20, 'name': 'John'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 23, 'name': 'Alice'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 25, 'name': 'George'}"),
                BSONUtil.jsonToDocumentThenBytes("{'age': 35, 'name': 'Claire'}")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'age': {'$ne': null}}");
        assertInstanceOf(IndexScanNode.class, planWithParams.plan());
        QueryOptions config = QueryOptions.builder().build();
        QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

        List<String> actualResult = new ArrayList<>();
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            for (ByteBuffer buffer : results) {
                actualResult.add(TestUtil.bsonToJsonWithoutId(buffer));
            }
        }

        List<String> expectedResult = List.of(
                "{\"age\": 20, \"name\": \"John\"}",
                "{\"age\": 23, \"name\": \"Alice\"}",
                "{\"age\": 25, \"name\": \"George\"}",
                "{\"age\": 35, \"name\": \"Claire\"}");
        assertEquals(expectedResult, actualResult);
    }

    @Test
    void shouldReturnEmptyResultWhenAllDocumentsMatchNeCondition() {
        final String TEST_BUCKET_NAME = "test-bucket-ne-all-match";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            documents.add(BSONUtil.jsonToDocumentThenBytes("{'status': 'ALIVE'}"));
        }

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        PlanWithParams planWithParams = createPlanWithParams(metadata, "{'status': {'$ne': 'ALIVE'}}");
        assertInstanceOf(FullScanNode.class, planWithParams.plan());

        QueryOptions config = QueryOptions.builder().build();
        QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            assertTrue(results.isEmpty());
        }
    }
}
