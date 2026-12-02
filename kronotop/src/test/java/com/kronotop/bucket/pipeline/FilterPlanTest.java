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
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.bql.BqlParser;
import com.kronotop.bucket.bql.ParameterExtractor;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.TestIndexDefinitions;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class FilterPlanTest extends BasePipelineTest {

    private PlanWithParams createFilterPlan(BucketMetadata metadata, String query) {
        BqlExpr expr = BqlParser.parse(query.getBytes(StandardCharsets.UTF_8));
        List<BqlValue> parameters = ParameterExtractor.extract(expr);
        FullScanNode plan = bucketService.getPlanner().planFilter(context, metadata, expr, parameters, true, planCacheMaxTtl);
        return new PlanWithParams(plan, parameters);
    }

    @Test
    void shouldPlanFullScanWhenFilterFieldIsIndexed() {
        // Behavior: A single-field index on age. The filter plan of age > 5 and city = 'x' is
        // a full scan, although age is indexed. Running it returns only Order1, the document
        // that meets both conditions. Order2 fails the age condition and Order3 fails the city
        // condition.
        final String BUCKET = "test-filter-plan-indexed-field";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);
        insertDocumentsAndGetObjectIds(BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Order1', 'age': 10, 'city': 'x'}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Order2', 'age': 3, 'city': 'x'}"),
                BSONUtil.jsonToDocumentThenBytes("{'name': 'Order3', 'age': 10, 'city': 'y'}")
        ));

        PlanWithParams planWithParams = createFilterPlan(metadata, "{'age': {'$gt': 5}, 'city': 'x'}");

        assertInstanceOf(FullScanNode.class, planWithParams.plan());
        QueryOptions options = QueryOptions.builder().build();
        QueryContext ctx = new QueryContext(getSession(), metadata, options, planWithParams.plan(), planWithParams.parameters());
        try (Transaction tr = createTransaction()) {
            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            assertEquals(Set.of("Order1"), extractNamesFromResults(results));
        }
    }

    @Test
    void shouldCacheFilterPlanUnderItsOwnKey() {
        // Behavior: A single-field index on age and the plan cache on. The query age = 25 is
        // planned as a query, then as a filter plan, then as a query again. The query plan is
        // an index scan and the filter plan is a full scan. The second query plan is the same
        // cached object as the first, so the filter plan did not replace it.
        final String BUCKET = "test-filter-plan-cache-key";

        SingleFieldIndexDefinition ageIndex = TestIndexDefinitions.singleField("age-idx", "age", BsonType.INT32, false);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET, ageIndex);

        PipelineNode queryPlan = createPlanWithParams(metadata, "{'age': 25}").plan();
        PipelineNode filterPlan = createFilterPlan(metadata, "{'age': 25}").plan();
        PipelineNode cachedQueryPlan = createPlanWithParams(metadata, "{'age': 25}").plan();
        PipelineNode cachedFilterPlan = createFilterPlan(metadata, "{'age': 25}").plan();

        assertInstanceOf(IndexScanNode.class, queryPlan);
        assertInstanceOf(FullScanNode.class, filterPlan);
        assertSame(queryPlan, cachedQueryPlan);
        assertSame(filterPlan, cachedFilterPlan);
    }

    @Test
    void shouldReturnNullFilterPlanWhenQueryMatchesNothing() {
        // Behavior: The filter plan of tags $in [] is null, because the filter matches no
        // document.
        final String BUCKET = "test-filter-plan-matches-nothing";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(BUCKET);

        PlanWithParams planWithParams = createFilterPlan(metadata, "{'tags': {'$in': []}}");

        assertNull(planWithParams.plan());
    }
}
