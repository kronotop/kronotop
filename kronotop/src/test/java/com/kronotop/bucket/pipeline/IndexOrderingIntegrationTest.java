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
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.CompoundIndexField;
import com.kronotop.bucket.index.IndexStatus;
import com.kronotop.bucket.index.NullPosition;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SortDirection;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Integration tests for queries on indexes with each sort direction and null position.
 */
class IndexOrderingIntegrationTest extends BasePipelineTest {
    private static final List<Integer> PRICES = List.of(50, 101, 829, 990, 1000);

    private static final String WITHOUT_PRICE = "{\"name\": \"no-price\"}";

    private BucketMetadata createPriceBucket(String bucket, SortDirection direction, NullPosition nullPosition, boolean withNull) {
        return createPriceBucket(bucket, direction, nullPosition, withNull ? "{'price': null}" : null);
    }

    private BucketMetadata createPriceBucket(String bucket, SortDirection direction, NullPosition nullPosition, String extraDocument) {
        SingleFieldIndexDefinition priceIndex = SingleFieldIndexDefinition.create(
                "price-idx", "price", BsonType.INT32, direction, nullPosition, false, IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(bucket, priceIndex);

        List<byte[]> documents = new ArrayList<>();
        for (Integer price : PRICES) {
            documents.add(BSONUtil.jsonToDocumentThenBytes("{'price': " + price + "}"));
        }
        if (extraDocument != null) {
            documents.add(BSONUtil.jsonToDocumentThenBytes(extraDocument));
        }
        insertDocumentsAndGetObjectIds(bucket, documents);
        return metadata;
    }

    private BucketMetadata createCategoryPriceBucket(String bucket, SortDirection priceDirection, NullPosition priceNullPosition, boolean withNull) {
        return createCategoryPriceBucket(bucket, SortDirection.ASC, priceDirection, priceNullPosition, withNull);
    }

    private BucketMetadata createCategoryPriceBucket(String bucket, SortDirection categoryDirection,
                                                     SortDirection priceDirection, NullPosition priceNullPosition, boolean withNull) {
        CompoundIndexDefinition compoundIndex = CompoundIndexDefinition.create("idx_category_price", List.of(
                new CompoundIndexField("category", BsonType.STRING, categoryDirection, NullPosition.FIRST, false),
                new CompoundIndexField("price", BsonType.INT32, priceDirection, priceNullPosition, false)
        ), IndexStatus.WAITING);
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(bucket,
                new SingleFieldIndexDefinition[]{}, new CompoundIndexDefinition[]{compoundIndex});

        List<byte[]> documents = new ArrayList<>();
        for (Integer price : PRICES) {
            documents.add(BSONUtil.jsonToDocumentThenBytes("{'category': 'a', 'price': " + price + "}"));
        }
        documents.add(BSONUtil.jsonToDocumentThenBytes("{'category': 'b', 'price': 500}"));
        if (withNull) {
            documents.add(BSONUtil.jsonToDocumentThenBytes("{'category': 'a', 'price': null}"));
        }
        insertDocumentsAndGetObjectIds(bucket, documents);
        return metadata;
    }

    private List<String> categoryPrices(Integer... prices) {
        List<String> documents = new ArrayList<>();
        for (Integer price : prices) {
            documents.add("{\"category\": \"a\", \"price\": " + price + "}");
        }
        return documents;
    }

    private QueryOptions.Builder sortByPrice(SortDirection direction) {
        return QueryOptions.builder().sortByField("price").sortDirection(direction);
    }

    private List<String> runQuery(BucketMetadata metadata, String query, String sortByField, QueryOptions options) {
        PlanWithParams planWithParams = createPlanWithParams(metadata, query, sortByField);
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
        return actualResult;
    }

    private List<String> prices(Integer... prices) {
        List<String> documents = new ArrayList<>();
        for (Integer price : prices) {
            documents.add("{\"price\": " + price + "}");
        }
        return documents;
    }

    @Test
    void shouldReturnDescendingPricesWhenIndexIsDescAndNoSortBy() {
        // Behavior: With a DESC index on price and no SORTBY, {'price': {'$gt': 100}} returns the
        // matching documents from the highest price to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-no-sortby", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(prices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldSortDescendingOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$gt': 100}} with SORTBY price DESC
        // returns the matching documents from the highest price to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-sortby-desc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.DESC).build());

        assertEquals(prices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldSortAscendingOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$gt': 100}} with SORTBY price ASC
        // returns the matching documents from the lowest price to the highest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-sortby-asc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.ASC).build());

        assertEquals(prices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldReturnRangeOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$gt': 100, '$lt': 1000}} returns only
        // the prices between the two bounds, from the highest to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-range", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100, '$lt': 1000}}", null, QueryOptions.builder().build());

        assertEquals(prices(990, 829, 101), actualResult);
    }

    @Test
    void shouldFindEqualValueOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': 829} returns only the document with
        // that price.
        BucketMetadata metadata = createPriceBucket("test-desc-index-eq", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': 829}", null, QueryOptions.builder().build());

        assertEquals(prices(829), actualResult);
    }

    @Test
    void shouldReturnEveryMatchAcrossPagesOnDescIndex() {
        // Behavior: With a DESC index on price and a batch size of 2, {'price': {'$gt': 100}}
        // returns every matching document across the pages, from the highest price to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-pagination", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", null, QueryOptions.builder().batch(2).build());

        assertEquals(prices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldIncludeBoundForGteOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$gte': 829}} returns 829 and every
        // higher price, from the highest to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-gte", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gte': 829}}", null, QueryOptions.builder().build());

        assertEquals(prices(1000, 990, 829), actualResult);
    }

    @Test
    void shouldIncludeBoundForLteOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$lte': 829}} returns 829 and every
        // lower price, from the highest to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-lte", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$lte': 829}}", null, QueryOptions.builder().build());

        assertEquals(prices(829, 101, 50), actualResult);
    }

    @Test
    void shouldReturnRangeWithInclusiveLowerBoundOnDescIndex() {
        // Behavior: With a DESC index on price, {'price': {'$gte': 101, '$lt': 990}} returns 101
        // but not 990, from the highest price to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-range-gte-lt", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gte': 101, '$lt': 990}}", null, QueryOptions.builder().build());

        assertEquals(prices(829, 101), actualResult);
    }

    @Test
    void shouldExcludeValueFromNotEqualOnDescIndex() {
        // Behavior: With a DESC index on price that puts nulls last, {'price': {'$ne': 829}}
        // returns every document except the one with price 829, from the highest price to the
        // lowest, and the null price at the end.
        BucketMetadata metadata = createPriceBucket("test-desc-index-ne", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$ne': 829}}", null, QueryOptions.builder().build());

        assertEquals(prices(1000, 990, 101, 50, null), actualResult);
    }

    @Test
    void shouldIncludeDocumentWithoutPriceInNotEqual() {
        // Behavior: With a DESC index on price that puts nulls last, {'price': {'$ne': 829}}
        // returns every document except the one with price 829, from the highest price to the
        // lowest, and the document that has no price field at the end.
        BucketMetadata metadata = createPriceBucket("test-desc-index-ne-missing", SortDirection.DESC, NullPosition.LAST, WITHOUT_PRICE);

        List<String> actualResult = runQuery(metadata, "{'price': {'$ne': 829}}", null, QueryOptions.builder().build());

        List<String> expectedResult = prices(1000, 990, 101, 50);
        expectedResult.add(WITHOUT_PRICE);
        assertEquals(expectedResult, actualResult);
    }

    @Test
    void shouldReturnEveryMatchAcrossPagesWhenSortingAscendingOnDescIndex() {
        // Behavior: With a DESC index on price and a batch size of 2, {'price': {'$gt': 100}}
        // with SORTBY price ASC returns every matching document across the pages, from the lowest
        // price to the highest.
        BucketMetadata metadata = createPriceBucket("test-desc-index-pagination-sortby-asc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.ASC).batch(2).build());

        assertEquals(prices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldReturnDescendingPricesOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC) and no SORTBY,
        // {'category': 'a', 'price': {'$gt': 100}} returns the matching documents of category 'a'
        // from the highest price to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-index-desc-field", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldReturnLessThanOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC with nulls last),
        // {'category': 'a', 'price': {'$lt': 1000}} returns the lower prices of category 'a' from
        // the highest to the lowest, without the document whose price is null.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-lt", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$lt': 1000}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(990, 829, 101, 50), actualResult);
    }

    @Test
    void shouldIncludeBoundForGteOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': {'$gte': 829}} returns the price 829 and every higher price,
        // from the highest to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-gte", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gte': 829}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(1000, 990, 829), actualResult);
    }

    @Test
    void shouldIncludeBoundForLteOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': {'$lte': 829}} returns the price 829 and every lower price,
        // from the highest to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-lte", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$lte': 829}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(829, 101, 50), actualResult);
    }

    @Test
    void shouldReturnRangeOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': {'$gte': 101, '$lt': 990}} includes the lower bound 101 and
        // excludes the upper bound 990.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-range", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gte': 101, '$lt': 990}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(829, 101), actualResult);
    }

    @Test
    void shouldFindEqualValuesOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': 829} returns only the document with that category and price.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-eq", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': 829}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(829), actualResult);
    }

    @Test
    void shouldFindNullOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC with nulls last),
        // {'category': 'a', 'price': {'$eq': null}} returns only the document of category 'a'
        // whose price is null.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-eq-null", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$eq': null}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices((Integer) null), actualResult);
    }

    @Test
    void shouldExcludeNullFromGreaterThanOnCompoundIndexWhenDescNullsFirst() {
        // Behavior: With a compound index on (category ASC, price DESC with nulls first),
        // {'category': 'a', 'price': {'$gt': 100}} does not return the document of category 'a'
        // whose price is null.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-nulls-first-gt", SortDirection.DESC, NullPosition.FIRST, true);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldExcludeNullFromGreaterThanOnCompoundIndexWhenAscNullsLast() {
        // Behavior: With a compound index on (category ASC, price ASC with nulls last),
        // {'category': 'a', 'price': {'$gt': 100}} does not return the document of category 'a'
        // whose price is null.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-asc-nulls-last-gt", SortDirection.ASC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldSortAscendingOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': {'$gt': 100}} with SORTBY price ASC returns the matching
        // documents from the lowest price to the highest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-sortby-asc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.ASC).build());

        assertEquals(categoryPrices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldSortDescendingOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC),
        // {'category': 'a', 'price': {'$gt': 100}} with SORTBY price DESC returns the matching
        // documents from the highest price to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-sortby-desc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.DESC).build());

        assertEquals(categoryPrices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldReturnEveryMatchAcrossPagesOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC) and a batch size of 2,
        // {'category': 'a', 'price': {'$gt': 100}} returns every matching document across the
        // pages, from the highest price to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-pagination", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", null, QueryOptions.builder().batch(2).build());

        assertEquals(categoryPrices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldReturnEveryMatchAcrossPagesWhenSortingAscendingOnCompoundIndexWithDescField() {
        // Behavior: With a compound index on (category ASC, price DESC) and a batch size of 2,
        // {'category': 'a', 'price': {'$gt': 100}} with SORTBY price ASC returns every matching
        // document across the pages, from the lowest price to the highest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-pagination-asc", SortDirection.DESC, NullPosition.LAST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", "price", sortByPrice(SortDirection.ASC).batch(2).build());

        assertEquals(categoryPrices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldMatchEqPrefixOnDescFieldOfCompoundIndex() {
        // Behavior: With a compound index on (category DESC, price ASC),
        // {'category': 'a', 'price': {'$gt': 100}} returns only the matching documents of
        // category 'a', from the lowest price to the highest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-prefix", SortDirection.DESC, SortDirection.ASC, NullPosition.FIRST, false);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldExcludeNullFromRangeOnCompoundIndex() {
        // Behavior: With a compound index on (category ASC, price ASC with nulls first),
        // {'category': 'a', 'price': {'$lt': 1000}} does not return the document of category 'a'
        // whose price is null.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-index-null-range", SortDirection.ASC, NullPosition.FIRST, true);

        List<String> actualResult = runQuery(metadata, "{'category': 'a', 'price': {'$lt': 1000}}", null, QueryOptions.builder().build());

        assertEquals(categoryPrices(50, 101, 829, 990), actualResult);
    }

    @Test
    void shouldExcludeNullFromLessThanWhenAscIndexHasNullsFirst() {
        // Behavior: With an ASC index on price that puts nulls first, {'price': {'$lt': 1000}}
        // does not return the document whose price is null.
        BucketMetadata metadata = createPriceBucket("test-asc-nulls-first-lt", SortDirection.ASC, NullPosition.FIRST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$lt': 1000}}", null, QueryOptions.builder().build());

        assertEquals(prices(50, 101, 829, 990), actualResult);
    }

    @Test
    void shouldExcludeNullFromGreaterThanWhenAscIndexHasNullsLast() {
        // Behavior: With an ASC index on price that puts nulls last, {'price': {'$gt': 100}}
        // does not return the document whose price is null.
        BucketMetadata metadata = createPriceBucket("test-asc-nulls-last-gt", SortDirection.ASC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(prices(101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldFindNullOnDescIndex() {
        // Behavior: With a DESC index on price that puts nulls last, {'price': {'$eq': null}}
        // returns only the document whose price is null.
        BucketMetadata metadata = createPriceBucket("test-desc-index-null-eq", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$eq': null}}", null, QueryOptions.builder().build());

        assertEquals(prices((Integer) null), actualResult);
    }

    @Test
    void shouldExcludeNullFromGreaterThanWhenNullsFirst() {
        // Behavior: With a DESC index on price that puts nulls first, {'price': {'$gt': 100}}
        // does not return the document whose price is null.
        BucketMetadata metadata = createPriceBucket("test-desc-nulls-first-gt", SortDirection.DESC, NullPosition.FIRST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(prices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldExcludeNullFromLessThanWhenNullsLast() {
        // Behavior: With a DESC index on price that puts nulls last, {'price': {'$lt': 1000}}
        // does not return the document whose price is null.
        BucketMetadata metadata = createPriceBucket("test-desc-nulls-last-lt", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{'price': {'$lt': 1000}}", null, QueryOptions.builder().build());

        assertEquals(prices(990, 829, 101, 50), actualResult);
    }

    @Test
    void shouldPutNullLastWhenDescIndexHasNullsLast() {
        // Behavior: With a DESC index on price that puts nulls last, {} with SORTBY price DESC
        // returns the prices from the highest to the lowest and the null price at the end.
        BucketMetadata metadata = createPriceBucket("test-desc-nulls-last-sortby", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.DESC).build());

        assertEquals(prices(1000, 990, 829, 101, 50, null), actualResult);
    }

    @Test
    void shouldPutNullFirstWhenDescIndexHasNullsFirst() {
        // Behavior: With a DESC index on price that puts nulls first, {} with SORTBY price DESC
        // returns the null price at the start and then the prices from the highest to the lowest.
        BucketMetadata metadata = createPriceBucket("test-desc-nulls-first-sortby", SortDirection.DESC, NullPosition.FIRST, true);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.DESC).build());

        assertEquals(prices(null, 1000, 990, 829, 101, 50), actualResult);
    }

    @Test
    void shouldExcludeDocumentWithoutPriceFromGreaterThan() {
        // Behavior: With a DESC index on price that puts nulls first, {'price': {'$gt': 100}}
        // does not return the document that has no price field.
        BucketMetadata metadata = createPriceBucket("test-missing-price-gt", SortDirection.DESC, NullPosition.FIRST, WITHOUT_PRICE);

        List<String> actualResult = runQuery(metadata, "{'price': {'$gt': 100}}", null, QueryOptions.builder().build());

        assertEquals(prices(1000, 990, 829, 101), actualResult);
    }

    @Test
    void shouldFindDocumentWithoutPriceWhenQueryingNull() {
        // Behavior: With a DESC index on price that puts nulls last, {'price': {'$eq': null}}
        // returns the document that has no price field.
        BucketMetadata metadata = createPriceBucket("test-missing-price-eq-null", SortDirection.DESC, NullPosition.LAST, WITHOUT_PRICE);

        List<String> actualResult = runQuery(metadata, "{'price': {'$eq': null}}", null, QueryOptions.builder().build());

        assertEquals(List.of(WITHOUT_PRICE), actualResult);
    }

    @Test
    void shouldPutDocumentWithoutPriceLastWhenDescIndexHasNullsLast() {
        // Behavior: With a DESC index on price that puts nulls last, {} with SORTBY price DESC
        // returns the prices from the highest to the lowest and the document that has no price
        // field at the end.
        BucketMetadata metadata = createPriceBucket("test-missing-price-sortby", SortDirection.DESC, NullPosition.LAST, WITHOUT_PRICE);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.DESC).build());

        List<String> expectedResult = prices(1000, 990, 829, 101, 50);
        expectedResult.add(WITHOUT_PRICE);
        assertEquals(expectedResult, actualResult);
    }

    @Test
    void shouldPutNullFirstWhenSortingAscendingOnDescIndexWithNullsLast() {
        // Behavior: With a DESC index on price that puts nulls last, {} with SORTBY price ASC
        // reads the index in reverse. It returns the null price at the start and then the prices
        // from the lowest to the highest.
        BucketMetadata metadata = createPriceBucket("test-desc-nulls-last-sortby-asc", SortDirection.DESC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.ASC).build());

        assertEquals(prices(null, 50, 101, 829, 990, 1000), actualResult);
    }

    @Test
    void shouldPutNullLastWhenAscIndexHasNullsLast() {
        // Behavior: With an ASC index on price that puts nulls last, {} with SORTBY price ASC
        // returns the prices from the lowest to the highest and the null price at the end.
        BucketMetadata metadata = createPriceBucket("test-asc-nulls-last-sortby", SortDirection.ASC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.ASC).build());

        assertEquals(prices(50, 101, 829, 990, 1000, null), actualResult);
    }

    @Test
    void shouldPutNullFirstWhenSortingDescendingOnAscIndexWithNullsLast() {
        // Behavior: With an ASC index on price that puts nulls last, {} with SORTBY price DESC
        // reads the index in reverse. It returns the null price at the start and then the prices
        // from the highest to the lowest.
        BucketMetadata metadata = createPriceBucket("test-asc-nulls-last-sortby-desc", SortDirection.ASC, NullPosition.LAST, true);

        List<String> actualResult = runQuery(metadata, "{}", "price", sortByPrice(SortDirection.DESC).build());

        assertEquals(prices(null, 1000, 990, 829, 101, 50), actualResult);
    }

    @Test
    void shouldPutNullFirstInsideCategoryOnCompoundIndexWhenDescNullsFirst() {
        // Behavior: With a compound index on (category ASC, price DESC with nulls first) and no
        // SORTBY, {'category': 'a'} scans the compound index. It returns the document of category
        // 'a' whose price is null at the start and then the other documents of category 'a' from
        // the highest price to the lowest.
        BucketMetadata metadata = createCategoryPriceBucket("test-compound-desc-nulls-first-order", SortDirection.DESC, NullPosition.FIRST, true);
        String query = "{'category': 'a'}";
        assertInstanceOf(CompoundIndexScanNode.class, createPlanWithParams(metadata, query).plan());

        List<String> actualResult = runQuery(metadata, query, null, QueryOptions.builder().build());

        assertEquals(categoryPrices(null, 1000, 990, 829, 101, 50), actualResult);
    }
}
