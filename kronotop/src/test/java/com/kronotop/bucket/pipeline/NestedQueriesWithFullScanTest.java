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
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NestedQueriesWithFullScanTest extends BasePipelineTest {

    @Test
    void shouldReturnCorrectIntersectionForNestedAndOrQuery() {
        final String TEST_BUCKET_NAME = "test-bucket-nested-investigation";

        // Create bucket metadata without any secondary indexes
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Laptop\", \"quantity\": 10, \"price\": 1200, \"category\": \"electronics\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Headphones\", \"quantity\": 3, \"price\": 50, \"category\": \"electronics\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book A\", \"quantity\": 7, \"price\": 12, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book B\", \"quantity\": 2, \"price\": 20, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Pen\", \"quantity\": 30, \"price\": 2, \"category\": \"stationery\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Notebook\", \"quantity\": 15, \"price\": 6, \"category\": \"stationery\" }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String complexQuery = """
                    {
                      "$and": [
                        {
                          "$or": [
                            { "quantity": { "$gt": 5 } },
                            { "price": { "$lt": 10 } }
                          ]
                        },
                        {
                          "$or": [
                            { "category": { "$eq": "book" } },
                            {
                              "$and": [
                                { "category": { "$eq": "electronics" } },
                                { "price": { "$gt": 100 } }
                              ]
                            }
                          ]
                        }
                      ]
                    }
                    """;

            PlanWithParams planWithParams = createPlanWithParams(metadata, complexQuery);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            assertEquals(2, results.size(),
                    "Nested AND/OR query should return exactly 2 documents (Laptop and Book A)");

            List<String> resultNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();

            assertEquals(List.of("Book A", "Laptop"), resultNames,
                    "Result should contain exactly Laptop and Book A");
        }
    }

    @Test
    void shouldReturnCorrectUnionForNestedOrWithAndBranches() {
        final String TEST_BUCKET_NAME = "test-bucket-nested-or-and";

        // Create bucket metadata without any secondary indexes
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Phone\", \"quantity\": 2, \"price\": 800, \"category\": \"electronics\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"TV\", \"quantity\": 12, \"price\": 1500, \"category\": \"electronics\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book C\", \"quantity\": 1, \"price\": 8, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book D\", \"quantity\": 9, \"price\": 22, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Chair\", \"quantity\": 15, \"price\": 45, \"category\": \"furniture\" }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String nestedOrQuery = """
                    {
                      "$or": [
                        {
                          "$and": [
                            { "category": { "$eq": "book" } },
                            { "quantity": { "$gt": 5 } }
                          ]
                        },
                        {
                          "$and": [
                            { "category": { "$eq": "electronics" } },
                            { "price": { "$lt": 1000 } }
                          ]
                        }
                      ]
                    }
                    """;
            PlanWithParams planWithParams = createPlanWithParams(metadata, nestedOrQuery);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<String> expectedNames = List.of("Book D", "Phone");

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);
            assertEquals(2, results.size(), "Should return 2 matching documents");

            List<String> actualNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();
            assertEquals(expectedNames, actualNames);
        }
    }

    @Test
    void shouldHandleDeepNestedAndOrQueryWithMultipleFields() {
        final String TEST_BUCKET_NAME = "test-bucket-deep-nested";

        // Create bucket metadata without any secondary indexes
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Smartphone\", \"quantity\": 20, \"price\": 650, \"category\": \"electronics\", \"inStock\": true }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Tablet\", \"quantity\": 5, \"price\": 300, \"category\": \"electronics\", \"inStock\": false }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Science Book\", \"quantity\": 8, \"price\": 45, \"category\": \"book\", \"inStock\": true }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"History Book\", \"quantity\": 3, \"price\": 35, \"category\": \"book\", \"inStock\": true }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Sofa\", \"quantity\": 2, \"price\": 800, \"category\": \"furniture\", \"inStock\": false }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Table\", \"quantity\": 7, \"price\": 250, \"category\": \"furniture\", \"inStock\": true }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Marker Set\", \"quantity\": 40, \"price\": 15, \"category\": \"stationery\", \"inStock\": true }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String deepNestedQuery = """
                    {
                      "$and": [
                        {
                          "$or": [
                            { "quantity": { "$gte": 8 } },
                            {
                              "$and": [
                                { "price": { "$lt": 50 } },
                                { "inStock": { "$eq": true } }
                              ]
                            }
                          ]
                        },
                        {
                          "$or": [
                            {
                              "$and": [
                                { "category": { "$eq": "electronics" } },
                                { "price": { "$gte": 400 } }
                              ]
                            },
                            { "category": { "$eq": "furniture" } }
                          ]
                        }
                      ]
                    }
                    """;

            PlanWithParams planWithParams = createPlanWithParams(metadata, deepNestedQuery);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            assertEquals(1, results.size(),
                    "Deep nested AND/OR query should return exactly 1 document (Smartphone)");

            List<String> resultNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();

            assertEquals(List.of("Smartphone"), resultNames,
                    "Result should contain exactly Smartphone");

            /*
            DEEP NESTED QUERY ANALYSIS:

            First OR branch: quantity >= 8 OR (price < 50 AND inStock = true)
            - Smartphone: quantity=20 -> Match
            - Tablet: quantity=5, price=300 -> No match
            - Science Book: quantity=8 -> Match
            - History Book: quantity=3, price=35 AND inStock=true -> Match
            - Sofa: quantity=2, price=800 -> No match
            - Table: quantity=7, price=250 -> No match
            - Marker Set: quantity=40 -> Match
            -> First OR: {Smartphone, Science Book, History Book, Marker Set}

            Second OR branch: (category=electronics AND price>=400) OR category=furniture
            - Smartphone: category=electronics AND price=650 -> Match
            - Tablet: category=electronics AND price=300 -> No match
            - Science Book: category=book -> No match
            - History Book: category=book -> No match
            - Sofa: category=furniture -> Match
            - Table: category=furniture -> Match
            - Marker Set: category=stationery -> No match
            -> Second OR: {Smartphone, Sofa, Table}

            Final AND intersection:
            {Smartphone, Science Book, History Book, Marker Set} ∩ {Smartphone, Sofa, Table}
            = {Smartphone}

            EXPECTED RESULT: Smartphone only
            */
        }
    }

    @Test
    void shouldReturnCorrectUnionForNestedOrWithComplexAndBranches() {
        final String TEST_BUCKET_NAME = "test-bucket-nested-or-complex";

        // Create bucket metadata without any secondary indexes
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Laptop Pro\", \"quantity\": 15, \"price\": 1200, \"category\": \"electronics\", \"brand\": \"TechCorp\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Mouse Pad\", \"quantity\": 100, \"price\": 8, \"category\": \"accessories\", \"brand\": \"OfficeMax\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Math Textbook\", \"quantity\": 12, \"price\": 85, \"category\": \"book\", \"brand\": \"EduPress\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Novel Collection\", \"quantity\": 6, \"price\": 25, \"category\": \"book\", \"brand\": \"ReadMore\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Gaming Chair\", \"quantity\": 3, \"price\": 450, \"category\": \"furniture\", \"brand\": \"ComfortMax\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Standing Desk\", \"quantity\": 8, \"price\": 320, \"category\": \"furniture\", \"brand\": \"WorkSpace\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Printer Paper\", \"quantity\": 200, \"price\": 12, \"category\": \"office\", \"brand\": \"PaperCo\" }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String nestedOrWithAndQuery = """
                    {
                      "$or": [
                        {
                          "$and": [
                            { "category": { "$eq": "book" } },
                            { "price": { "$gt": 50 } }
                          ]
                        },
                        {
                          "$and": [
                            { "quantity": { "$gte": 100 } },
                            { "price": { "$lt": 20 } }
                          ]
                        },
                        {
                          "$and": [
                            { "category": { "$eq": "furniture" } },
                            { "brand": { "$eq": "WorkSpace" } }
                          ]
                        }
                      ]
                    }
                    """;

            PlanWithParams planWithParams = createPlanWithParams(metadata, nestedOrWithAndQuery);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            assertEquals(4, results.size(),
                    "Nested OR with AND branches should return exactly 4 documents");

            List<String> resultNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();

            assertEquals(List.of("Math Textbook", "Mouse Pad", "Printer Paper", "Standing Desk"), resultNames,
                    "Result should contain exactly Math Textbook, Mouse Pad, Printer Paper, and Standing Desk");

            /*
            NESTED OR WITH COMPLEX AND BRANCHES ANALYSIS:

            First AND branch: category=book AND price>50
            - Laptop Pro: category=electronics -> No match
            - Mouse Pad: category=accessories -> No match
            - Math Textbook: category=book AND price=85 -> Match
            - Novel Collection: category=book AND price=25 -> No match
            - Gaming Chair: category=furniture -> No match
            - Standing Desk: category=furniture -> No match
            - Printer Paper: category=office -> No match
            -> First AND: {Math Textbook}

            Second AND branch: quantity>=100 AND price<20
            - Laptop Pro: quantity=15 -> No match
            - Mouse Pad: quantity=100 AND price=8 -> Match
            - Math Textbook: quantity=12 -> No match
            - Novel Collection: quantity=6 -> No match
            - Gaming Chair: quantity=3 -> No match
            - Standing Desk: quantity=8 -> No match
            - Printer Paper: quantity=200 AND price=12 -> Match
            -> Second AND: {Mouse Pad, Printer Paper}

            Third AND branch: category=furniture AND brand=WorkSpace
            - Laptop Pro: category=electronics -> No match
            - Mouse Pad: category=accessories -> No match
            - Math Textbook: category=book -> No match
            - Novel Collection: category=book -> No match
            - Gaming Chair: category=furniture AND brand=ComfortMax -> No match
            - Standing Desk: category=furniture AND brand=WorkSpace -> Match
            - Printer Paper: category=office -> No match
            -> Third AND: {Standing Desk}

            OR union: {Math Textbook} ∪ {Mouse Pad, Printer Paper} ∪ {Standing Desk}
            = {Math Textbook, Mouse Pad, Printer Paper, Standing Desk}

            EXPECTED RESULT: Math Textbook, Mouse Pad, Printer Paper, Standing Desk
            */
        }
    }

    @Test
    void shouldReturnEmptyForNestedQueryWithContradictoryAnd() {
        final String TEST_BUCKET_NAME = "test-bucket-nested-or-complex";

        // Create bucket metadata without any secondary indexes
        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Laptop Pro\", \"quantity\": 15, \"price\": 1200, \"category\": \"electronics\", \"brand\": \"TechCorp\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Mouse Pad\", \"quantity\": 100, \"price\": 8, \"category\": \"accessories\", \"brand\": \"OfficeMax\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Math Textbook\", \"quantity\": 12, \"price\": 85, \"category\": \"book\", \"brand\": \"EduPress\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Novel Collection\", \"quantity\": 6, \"price\": 25, \"category\": \"book\", \"brand\": \"ReadMore\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Gaming Chair\", \"quantity\": 3, \"price\": 450, \"category\": \"furniture\", \"brand\": \"ComfortMax\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Standing Desk\", \"quantity\": 8, \"price\": 320, \"category\": \"furniture\", \"brand\": \"WorkSpace\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Printer Paper\", \"quantity\": 200, \"price\": 12, \"category\": \"office\", \"brand\": \"PaperCo\" }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String nestedOrWithAndQuery = """
                    {
                      "$or": [
                        {
                          "$and": [
                            { "category": { "$eq": "book" } },
                            { "price": { "$gt": 50 } }
                          ]
                        },
                        {
                          "$and": [
                            { "quantity": { "$gte": 100 } },
                            { "price": { "$lt": 20 } }
                          ]
                        },
                        {
                          "$and": [
                            { "category": { "$eq": "furniture" } },
                            { "category": { "$ne": "furniture" } }
                          ]
                        }
                      ]
                    }
                    """;

            PlanWithParams planWithParams = createPlanWithParams(metadata, nestedOrWithAndQuery);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            assertEquals(3, results.size(),
                    "Nested OR with AND branches should return exactly 4 documents");

            List<String> resultNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();

            assertEquals(List.of("Math Textbook", "Mouse Pad", "Printer Paper"), resultNames,
                    "Result should contain exactly Math Textbook, Mouse Pad and Printer Paper");
        }
    }

    @Test
    void shouldReturnUnionForOrWithAndThatHasTwoRangeBoundsAndAnotherFilter() {
        // Behavior: The bucket has no secondary index. The query is an $or. One branch is an $and with
        // price >= 10, price < 30 and category == "book". The other branch is name == "Pen". The query
        // returns Book A, Book B and Pen.
        final String TEST_BUCKET_NAME = "test-bucket-or-and-range-bounds";

        BucketMetadata metadata = createIndexesAndLoadBucketMetadata(TEST_BUCKET_NAME);

        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Laptop\", \"price\": 1200, \"category\": \"electronics\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book A\", \"price\": 12, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book B\", \"price\": 20, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Book C\", \"price\": 40, \"category\": \"book\" }"),
                BSONUtil.jsonToDocumentThenBytes("{ \"name\": \"Pen\", \"price\": 2, \"category\": \"stationery\" }")
        );

        insertDocumentsAndGetObjectIds(TEST_BUCKET_NAME, documents);

        try (Transaction tr = createTransaction()) {
            String query = """
                    {
                      "$or": [
                        {
                          "$and": [
                            { "price": { "$gte": 10 } },
                            { "price": { "$lt": 30 } },
                            { "category": { "$eq": "book" } }
                          ]
                        },
                        { "name": { "$eq": "Pen" } }
                      ]
                    }
                    """;

            PlanWithParams planWithParams = createPlanWithParams(metadata, query);
            QueryOptions config = QueryOptions.builder().build();
            QueryContext ctx = new QueryContext(getSession(), metadata, config, planWithParams.plan(), planWithParams.parameters());

            List<ByteBuffer> results = readExecutor.execute(tr, ctx);

            List<String> resultNames = results.stream()
                    .map(buf -> TestUtil.BsonDocumentFromByteBuffer(buf).getString("name").getValue())
                    .sorted()
                    .toList();
            assertEquals(List.of("Book A", "Book B", "Pen"), resultNames);
        }
    }
}