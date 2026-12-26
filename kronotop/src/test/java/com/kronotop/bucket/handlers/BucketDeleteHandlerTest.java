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

package com.kronotop.bucket.handlers;

import com.apple.foundationdb.KeySelector;
import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.TransactionalContext;
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BsonHelper;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.BucketMetadataUtil;
import com.kronotop.bucket.index.*;
import com.kronotop.cluster.Member;
import com.kronotop.cluster.Route;
import com.kronotop.cluster.RoutingService;
import com.kronotop.cluster.sharding.ShardStatus;
import com.kronotop.commands.BucketCommandBuilder;
import com.kronotop.commands.BucketCreateArgs;
import com.kronotop.commands.BucketQueryArgs;
import com.kronotop.commands.KronotopCommandBuilder;
import com.kronotop.server.RESPVersion;
import com.kronotop.server.Response;
import com.kronotop.server.resp3.*;
import com.kronotop.volume.VolumeSession;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonType;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;

class BucketDeleteHandlerTest extends BaseBucketHandlerTest {

    private static final String COLLATION_BUCKET = "collation-bucket";
    private static final String VECTOR_BUCKET = "vector-test-bucket";
    private static final String VECTOR_INDEX_JSON = "{\"$vector\": {\"field\": \"embedding\", \"dimensions\": 3, \"distance\": \"cosine\"}}";

    static Stream<Arguments> duplicateArguments() {
        return Stream.of(
                arguments("repeated LIMIT",
                        List.of("test-bucket", "{}", "LIMIT", "10", "LIMIT", "10"),
                        "ERR Duplicate argument: 'LIMIT'")
        );
    }

    @BeforeEach
    void setUp() {
        createBucket(TEST_BUCKET);
    }

    private void createBucketWithCollation(String bucketName, String collationJson) {
        BucketCommandBuilder<byte[], byte[]> cmd = new BucketCommandBuilder<>(ByteArrayCodec.INSTANCE);
        ByteBuf buf = Unpooled.buffer();
        cmd.create(bucketName, BucketCreateArgs.Builder
                .collation(collationJson)
                .shards(List.of(TEST_SHARD_ID))
                .ifNotExists()).encode(buf);
        Object response = runCommand(channel, buf);
        assertInstanceOf(SimpleStringRedisMessage.class, response);
    }

    @Test
    void shouldDeleteWithRegexFilter() {
        // Behavior: BUCKET.DELETE with a $regex filter removes only the matching string documents and returns their ObjectIds.
        List<byte[]> documents = List.of(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alana\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\"}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        insertDocumentsAndGetObjectIds(documents);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"name\": {\"$regex\": \"^Al\"}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(2, deletedObjectIds.size(), "Should delete the two documents whose name starts with 'Al'");

        ByteBuf queryBuf = Unpooled.buffer();
        cmd.query(TEST_BUCKET, "{}").encode(queryBuf);
        Object queryMsg = runCommand(channel, queryBuf);
        assertInstanceOf(MapRedisMessage.class, queryMsg);

        List<BsonDocument> remaining = extractEntries(queryMsg);
        assertEquals(1, remaining.size(), "Only 'Bob' should remain after the regex delete");
        assertEquals("Bob", remaining.getFirst().getString("name").getValue());
    }

    @Test
    void shouldDeleteWithAgeFilter() {
        // Behavior: Deleting documents with a filter returns ObjectIds of matched documents and removes them from the bucket.

        // Insert test documents with different ages
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25, \"city\": \"New York\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 35, \"city\": \"London\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 45, \"city\": \"Paris\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Diana\", \"age\": 28, \"city\": \"Tokyo\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Eve\", \"age\": 38, \"city\": \"Berlin\"}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        // Insert documents and collect object IDs
        Map<ObjectId, byte[]> insertedDocs = insertDocumentsAndGetObjectIds(testDocuments);
        List<ObjectId> allInsertedObjectIds = new ArrayList<>(insertedDocs.keySet());

        assertEquals(5, allInsertedObjectIds.size(), "Should have inserted 5 documents");

        // Delete documents with age > 30 using BUCKET.DELETE
        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$gt\": 30}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            deletedObjectIds = extractObjectIds(msg);
        }

        // Verify that we deleted the right number of documents (Bob: 35, Charlie: 45, Eve: 38)
        assertEquals(3, deletedObjectIds.size(), "Should have deleted 3 documents with age > 30");

        // Verify all deleted object IDs were from our original insert
        for (ObjectId deletedOid : deletedObjectIds) {
            assertTrue(allInsertedObjectIds.contains(deletedOid),
                    "Deleted object ID should be from original insert: " + deletedOid);
        }

        // Calculate remaining object IDs (should be Alice: 25, Diana: 28)
        List<ObjectId> expectedRemainingObjectIds = allInsertedObjectIds.stream()
                .filter(oid -> !deletedObjectIds.contains(oid))
                .toList();

        assertEquals(2, expectedRemainingObjectIds.size(), "Should have 2 remaining documents");

        // Query all remaining documents and verify
        Map<ObjectId, BsonDocument> actualRemainingDocuments = new LinkedHashMap<>();
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            for (BsonDocument doc : entries) {
                ObjectId oid = doc.getObjectId("_id").getValue();
                actualRemainingDocuments.put(oid, doc);
            }
        }

        // Verify that remaining documents match expectations
        assertEquals(expectedRemainingObjectIds.size(), actualRemainingDocuments.size(),
                "Query should return exactly the expected remaining documents");

        // Verify that all returned object IDs are in our expected set
        for (ObjectId actualOid : actualRemainingDocuments.keySet()) {
            assertTrue(expectedRemainingObjectIds.contains(actualOid),
                    "Remaining object ID should be in expected set: " + actualOid);
        }

        // Verify that remaining documents have age <= 30
        for (BsonDocument doc : actualRemainingDocuments.values()) {
            BsonInt32 age = doc.getInt32("age");
            assertNotNull(age, "Document should have age field");
            assertTrue(age.getValue() <= 30, "Remaining document should have age <= 30, but was: " + age);
        }

        // Verify specific expected documents remain (Alice: 25, Diana: 28)
        Set<String> remainingNames = actualRemainingDocuments.values().stream()
                .map(doc -> doc.getString("name").getValue())
                .collect(Collectors.toSet());

        assertEquals(Set.of("Alice", "Diana"), remainingNames,
                "Should have Alice and Diana remaining after delete");
    }

    @Test
    void shouldHandleNoMatchingDeletes() {
        // Behavior: Deleting with a filter that matches no documents returns an empty object_ids array and leaves all documents intact.

        // Insert documents but delete with a filter that matches none
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 30}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        // Insert documents
        insertDocumentsAndGetObjectIds(testDocuments);

        // Try to delete documents with age > 50 (should match none)
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$gt\": 50}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<ObjectId> deletedIds = extractObjectIds(msg);
            assertEquals(0, deletedIds.size(), "Should delete no documents");
        }

        // Verify all documents still exist
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(2, entries.size(), "All documents should still exist");
        }
    }

    @Test
    void shouldDeleteAllDocuments() {
        // Behavior: Deleting with an empty filter removes all documents from the bucket and returns their ObjectIds.

        // Insert documents and delete all with an empty filter
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 30}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 35}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        // Insert documents
        Map<ObjectId, byte[]> insertedDocs = insertDocumentsAndGetObjectIds(testDocuments);
        List<ObjectId> insertedObjectIds = new ArrayList<>(insertedDocs.keySet());

        // Delete all documents with an empty filter
        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            deletedObjectIds = extractObjectIds(msg);
        }

        // Verify all documents were deleted
        assertEquals(3, deletedObjectIds.size(), "Should delete all 3 documents");
        assertTrue(insertedObjectIds.containsAll(deletedObjectIds),
                "All deleted object IDs should be from original insert");

        // Verify the bucket is empty
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(0, entries.size(), "Bucket should be empty after delete all");
        }
    }

    @Test
    void shouldDeleteWithinTransaction() {
        // Behavior: Delete within a BEGIN/COMMIT transaction is only committed after COMMIT; the correct documents are removed.

        // Insert test documents with different ages (outside transaction)
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25, \"city\": \"New York\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 35, \"city\": \"London\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 45, \"city\": \"Paris\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Diana\", \"age\": 28, \"city\": \"Tokyo\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Eve\", \"age\": 38, \"city\": \"Berlin\"}")
        );

        // Insert documents and collect object IDs
        Map<ObjectId, byte[]> insertedDocs = insertDocumentsAndGetObjectIds(testDocuments);
        List<ObjectId> allInsertedObjectIds = new ArrayList<>(insertedDocs.keySet());

        assertEquals(5, allInsertedObjectIds.size(), "Should have inserted 5 documents");

        // Delete documents with age > 30 within a transaction
        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        BucketCommandBuilder<String, String> bucketCmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(bucketCmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;

        // BEGIN
        {
            ByteBuf buf = Unpooled.buffer();
            // Create a new transaction
            kronotopCmd.begin().encode(buf);

            Object msg = runCommand(channel, buf);
            assertInstanceOf(SimpleStringRedisMessage.class, msg);
            SimpleStringRedisMessage actualMessage = (SimpleStringRedisMessage) msg;
            assertEquals(Response.OK, actualMessage.content());
        }

        // BUCKET.DELETE within transaction
        {
            ByteBuf buf = Unpooled.buffer();
            bucketCmd.delete(TEST_BUCKET, "{\"age\": {\"$gt\": 30}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            deletedObjectIds = extractObjectIds(msg);

            // Verify that we deleted the right number of documents (Bob: 35, Charlie: 45, Eve: 38)
            assertEquals(3, deletedObjectIds.size(), "Should have deleted 3 documents with age > 30");

            // Verify all deleted object IDs were from our original insert
            for (ObjectId deletedOid : deletedObjectIds) {
                assertTrue(allInsertedObjectIds.contains(deletedOid),
                        "Deleted object ID should be from original insert: " + deletedOid);
            }
        }

        // COMMIT
        {
            // Commit the changes
            ByteBuf buf = Unpooled.buffer();
            kronotopCmd.commit().encode(buf);

            Object msg = runCommand(channel, buf);
            assertInstanceOf(SimpleStringRedisMessage.class, msg);
            SimpleStringRedisMessage actualMessage = (SimpleStringRedisMessage) msg;
            assertEquals(Response.OK, actualMessage.content());
        }

        // Verify deletion by querying remaining documents
        Map<ObjectId, BsonDocument> actualRemainingDocuments = new LinkedHashMap<>();
        {
            ByteBuf buf = Unpooled.buffer();
            bucketCmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            for (BsonDocument doc : entries) {
                ObjectId oid = doc.getObjectId("_id").getValue();
                actualRemainingDocuments.put(oid, doc);
            }
        }

        // Verify that documents with age > 30 were deleted
        assertEquals(2, actualRemainingDocuments.size(), "Should have 2 remaining documents after transaction delete");

        // Verify that remaining documents have age <= 30
        for (BsonDocument doc : actualRemainingDocuments.values()) {
            Integer age = BsonHelper.getInteger(doc, "age");
            assertNotNull(age, "Document should have age field");
            assertTrue(age <= 30, "Remaining document should have age <= 30, but was: " + age);
        }

        // Verify specific expected documents remain (Alice: 25, Diana: 28)
        Set<String> remainingNames = actualRemainingDocuments.values().stream()
                .map(doc -> BsonHelper.getString(doc, "name"))
                .collect(Collectors.toSet());

        assertEquals(Set.of("Alice", "Diana"), remainingNames,
                "Should have Alice and Diana remaining after transaction delete");
    }

    @Test
    void shouldDeleteWithBatchAndAdvance() {
        // Behavior: Delete with BATCH restricts per-batch count; BUCKET.ADVANCE DELETE continues deleting remaining matches.

        // Insert test documents with different ages
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 35, \"city\": \"New York\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 40, \"city\": \"London\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 45, \"city\": \"Paris\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Diana\", \"age\": 25, \"city\": \"Tokyo\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Eve\", \"age\": 50, \"city\": \"Berlin\"}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        // Insert documents and collect object IDs
        Map<ObjectId, byte[]> insertedDocs = insertDocumentsAndGetObjectIds(testDocuments);
        List<ObjectId> allInsertedObjectIds = new ArrayList<>(insertedDocs.keySet());

        assertEquals(5, allInsertedObjectIds.size(), "Should have inserted 5 documents");

        // Delete documents with age > 30 using batch=1
        List<ObjectId> allDeletedObjectIds = new ArrayList<>();
        int cursorId;

        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$gt\": 30}}", BucketQueryArgs.Builder.batch(1)).encode(buf);
            Object msg = runCommand(channel, buf);

            assertInstanceOf(MapRedisMessage.class, msg);

            // Extract cursor_id
            cursorId = extractCursorId(msg);

            // Extract object_ids from initial delete response
            List<ObjectId> deletedIds = extractObjectIds(msg);
            allDeletedObjectIds.addAll(deletedIds);
        }

        // Should have deleted exactly 1 document in the first batch
        assertEquals(1, allDeletedObjectIds.size(), "Should have deleted exactly 1 document with batch=1");

        // Use BUCKET.ADVANCE DELETE to continue deleting remaining documents
        int maxAdvanceCalls = 10; // Safety limit
        int advanceCalls = 0;

        while (advanceCalls < maxAdvanceCalls) {
            ByteBuf buf = Unpooled.buffer();
            cmd.advanceDelete(cursorId).encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<ObjectId> advancedIds = extractObjectIds(msg);
            if (advancedIds.isEmpty()) {
                break;
            }

            allDeletedObjectIds.addAll(advancedIds);

            advanceCalls++;
        }

        // Should have deleted 4 documents total (age > 30: Alice=35, Bob=40, Charlie=45, Eve=50)
        assertEquals(4, allDeletedObjectIds.size(), "Should have deleted 4 documents with age > 30");

        // Verify all deleted object IDs were from our original insert
        for (ObjectId deletedOid : allDeletedObjectIds) {
            assertTrue(allInsertedObjectIds.contains(deletedOid),
                    "Deleted object ID should be from original insert: " + deletedOid);
        }

        // Query remaining documents to verify only Diana (age=25) remains
        Map<ObjectId, BsonDocument> remainingDocuments = new LinkedHashMap<>();
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            for (BsonDocument doc : entries) {
                ObjectId oid = doc.getObjectId("_id").getValue();
                remainingDocuments.put(oid, doc);
            }
        }

        // Verify only Diana (age=25) remains
        assertEquals(1, remainingDocuments.size(), "Should have 1 remaining document after delete");

        BsonDocument remainingDoc = remainingDocuments.values().iterator().next();
        assertEquals("Diana", BsonHelper.getString(remainingDoc, "name"), "Remaining document should be Diana");
        assertEquals(25, BsonHelper.getInteger(remainingDoc, "age"), "Remaining document should have age 25");

        // Verify that none of the remaining object IDs were deleted
        for (ObjectId remainingOid : remainingDocuments.keySet()) {
            assertFalse(allDeletedObjectIds.contains(remainingOid),
                    "Remaining object ID should NOT be in deleted object IDs: " + remainingOid);
        }
    }

    // Numeric Widening Tests

    @Test
    void shouldThrowUnsupportedArgumentExceptionWhenUsingSortBy() {
        // Behavior: BUCKET.DELETE does not support SORTBY; using it throws an error.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{}", BucketQueryArgs.Builder.sortBy("age", "ASC")).encode(buf);
        Object msg = runCommand(channel, buf);

        assertInstanceOf(ErrorRedisMessage.class, msg);
        ErrorRedisMessage errorMessage = (ErrorRedisMessage) msg;
        assertEquals("ERR 'SORTBY' is an unsupported argument", errorMessage.content());
    }

    @Test
    void shouldThrowBucketBeingRemovedExceptionWhenDeletingFromRemovedBucket() {
        // Behavior: Deleting from a bucket marked as removed returns a BUCKETBEINGREMOVED error.

        // Insert a document to create the bucket
        insertDocumentsAndGetObjectIds(List.of(TEST_DOCUMENT));

        // Get the bucket metadata and mark it as removed
        try (Transaction tr = context.getTransactionManager().create()) {
            BucketMetadata metadata = BucketMetadataUtil.reload(context, tr, TEST_NAMESPACE, TEST_BUCKET);
            TransactionalContext tx = new TransactionalContext(context, tr);
            BucketMetadataUtil.setRemoved(tx, metadata);
            tr.commit().join();
        }

        // Flush the bucket metadata cache so open reads the dropped status
        Runnable cleanup = context.getBucketMetadataCache().createEvictionWorker(context::now, 0);
        cleanup.run();

        // Try to delete from the removed bucket
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{}").encode(buf);
        Object msg = runCommand(channel, buf);

        assertInstanceOf(ErrorRedisMessage.class, msg);
        ErrorRedisMessage errorMessage = (ErrorRedisMessage) msg;
        assertEquals("BUCKETBEINGREMOVED Bucket 'test-bucket' is being removed", errorMessage.content());
    }

    @Test
    void shouldDeleteWithOrQueryBatchAndAdvance() {
        // Behavior: DELETE with $or on two indexed fields and batch=2 triggers child rewind in
        // UnionNode. Each ADVANCE DELETE batch deletes at most 2 documents. All matching documents
        // are deleted across multiple ADVANCE calls without missing or double-deleting.

        SingleFieldIndexDefinition typeIndex = TestIndexDefinitions.singleField("type-idx", "type", BsonType.STRING, false);
        SingleFieldIndexDefinition levelIndex = TestIndexDefinitions.singleField("level-idx", "level", BsonType.INT32, false);
        createIndexThenWaitForReadiness(typeIndex);
        createIndexThenWaitForReadiness(levelIndex);

        // 10 docs: 3 match both, 3 match type only, 2 match level only, 2 match neither
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"B1\", \"type\": \"active\", \"level\": 60}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"B2\", \"type\": \"active\", \"level\": 70}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"B3\", \"type\": \"active\", \"level\": 80}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"T1\", \"type\": \"active\", \"level\": 10}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"T2\", \"type\": \"active\", \"level\": 20}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"T3\", \"type\": \"active\", \"level\": 30}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"L1\", \"type\": \"inactive\", \"level\": 90}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"L2\", \"type\": \"inactive\", \"level\": 100}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"N1\", \"type\": \"inactive\", \"level\": 10}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"N2\", \"type\": \"inactive\", \"level\": 20}")
        );

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        Map<ObjectId, byte[]> insertedDocs = insertDocumentsAndGetObjectIds(testDocuments);
        assertEquals(10, insertedDocs.size());

        // DELETE with $or filter, batch=2
        List<ObjectId> allDeletedObjectIds = new ArrayList<>();
        int cursorId;

        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"$or\": [{\"type\": {\"$eq\": \"active\"}}, {\"level\": {\"$gt\": 50}}]}",
                    BucketQueryArgs.Builder.batch(2)).encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            cursorId = extractCursorId(msg);
            allDeletedObjectIds.addAll(extractObjectIds(msg));
        }

        assertTrue(allDeletedObjectIds.size() <= 2, "First batch should delete at most 2 documents");

        // ADVANCE DELETE until exhausted
        int maxAdvanceCalls = 15;
        int advanceCalls = 0;

        while (advanceCalls < maxAdvanceCalls) {
            ByteBuf buf = Unpooled.buffer();
            cmd.advanceDelete(cursorId).encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<ObjectId> advancedIds = extractObjectIds(msg);
            if (advancedIds.isEmpty()) {
                break;
            }

            assertTrue(advancedIds.size() <= 2, "Each batch should delete at most 2 documents");
            allDeletedObjectIds.addAll(advancedIds);
            advanceCalls++;
        }

        // 8 matching docs: B1-B3 (both), T1-T3 (type only), L1-L2 (level only)
        assertEquals(8, allDeletedObjectIds.size(), "Should have deleted 8 matching documents");

        // Verify no duplicate ObjectIds
        Set<ObjectId> uniqueDeletedIds = new HashSet<>(allDeletedObjectIds);
        assertEquals(allDeletedObjectIds.size(), uniqueDeletedIds.size(), "No duplicate deletes");

        // Verify remaining documents: only N1 and N2 should survive
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(2, entries.size(), "Should have 2 remaining documents");

            Set<String> remainingNames = new HashSet<>();
            for (BsonDocument doc : entries) {
                remainingNames.add(BsonHelper.getString(doc, "name"));
            }
            assertEquals(Set.of("N1", "N2"), remainingNames);
        }
    }

    private Object deleteWithArgs(BucketCommandBuilder<String, String> cmd, String query, BucketQueryArgs args) {
        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, query, args).encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(MapRedisMessage.class, msg);
        return msg;
    }

    private Object advanceDelete(BucketCommandBuilder<String, String> cmd, int cursorId) {
        ByteBuf buf = Unpooled.buffer();
        cmd.advanceDelete(cursorId).encode(buf);
        return runCommand(channel, buf);
    }

    private List<BsonDocument> queryAll(BucketCommandBuilder<String, String> cmd) {
        ByteBuf buf = Unpooled.buffer();
        cmd.query(TEST_BUCKET, "{}", BucketQueryArgs.Builder.batch(100)).encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(MapRedisMessage.class, msg);
        return extractEntries(msg);
    }

    private List<byte[]> identicalDocuments(int count) {
        List<byte[]> documents = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            documents.add(TEST_DOCUMENT);
        }
        return documents;
    }

    @Test
    void shouldStopDeleteCursorWhenLimitReachedAcrossAdvances() {
        // Behavior: LIMIT caps the total deletes across DELETE and ADVANCE DELETE rounds. The round
        // that fills the limit returns cursor_id -1, the cursor is removed, a later ADVANCE DELETE with
        // the old id fails, and the remaining documents are untouched.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        Set<ObjectId> insertedIds = insertDocumentsAndGetObjectIds(identicalDocuments(20)).keySet();
        assertEquals(20, insertedIds.size());

        Object first = deleteWithArgs(cmd, "{}", BucketQueryArgs.Builder.batch(3).limit(7));
        int cursorId = extractCursorId(first);
        assertNotEquals(-1, cursorId);
        List<ObjectId> firstIds = extractObjectIds(first);
        assertEquals(3, firstIds.size());
        List<ObjectId> deletedIds = new ArrayList<>(firstIds);

        Object second = advanceDelete(cmd, cursorId);
        assertInstanceOf(MapRedisMessage.class, second);
        assertEquals(cursorId, extractCursorId(second));
        List<ObjectId> secondIds = extractObjectIds(second);
        assertEquals(3, secondIds.size());
        deletedIds.addAll(secondIds);

        Object third = advanceDelete(cmd, cursorId);
        assertInstanceOf(MapRedisMessage.class, third);
        assertEquals(-1, extractCursorId(third));
        List<ObjectId> thirdIds = extractObjectIds(third);
        assertEquals(1, thirdIds.size());
        deletedIds.addAll(thirdIds);

        Object afterClose = advanceDelete(cmd, cursorId);
        assertNoSuchCursor(cursorId, afterClose);

        assertEquals(7, deletedIds.size());
        Set<ObjectId> uniqueDeletedIds = new HashSet<>(deletedIds);
        assertEquals(7, uniqueDeletedIds.size(), "No duplicate deletes");
        assertTrue(insertedIds.containsAll(deletedIds));

        List<BsonDocument> remaining = queryAll(cmd);
        assertEquals(13, remaining.size());
        for (BsonDocument doc : remaining) {
            assertFalse(uniqueDeletedIds.contains(doc.getObjectId("_id").getValue()));
        }
    }

    @Test
    void shouldReturnMinusOneWhenDeleteLimitFilledInFirstCall() {
        // Behavior: When the first DELETE call fills the LIMIT, it returns cursor_id -1 and deletes
        // exactly LIMIT documents even though BATCH is larger.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        insertDocumentsAndGetObjectIds(identicalDocuments(20));

        Object msg = deleteWithArgs(cmd, "{}", BucketQueryArgs.Builder.batch(10).limit(5));
        assertEquals(-1, extractCursorId(msg));
        assertEquals(5, extractObjectIds(msg).size());

        assertEquals(15, queryAll(cmd).size());
    }

    @Test
    void shouldReturnMinusOneWhenDeleteResultSetEndsInFirstCall() {
        // Behavior: When fewer documents match than BATCH, BUCKET.DELETE deletes all of them and
        // returns cursor_id -1.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        insertDocumentsAndGetObjectIds(identicalDocuments(3));

        Object msg = deleteWithArgs(cmd, "{}", BucketQueryArgs.Builder.batch(10));
        assertEquals(-1, extractCursorId(msg));
        assertEquals(3, extractObjectIds(msg).size());

        assertEquals(0, queryAll(cmd).size());
    }

    @Test
    void shouldCloseDeleteCursorWhenLastBatchIsPartial() {
        // Behavior: With 7 matching documents and BATCH 5, ADVANCE DELETE deletes the last 2
        // documents and returns cursor_id -1. A later ADVANCE DELETE with the old id fails.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        insertDocumentsAndGetObjectIds(identicalDocuments(7));

        Object first = deleteWithArgs(cmd, "{}", BucketQueryArgs.Builder.batch(5));
        int cursorId = extractCursorId(first);
        assertNotEquals(-1, cursorId);
        assertEquals(5, extractObjectIds(first).size());

        Object second = advanceDelete(cmd, cursorId);
        assertInstanceOf(MapRedisMessage.class, second);
        assertEquals(-1, extractCursorId(second));
        assertEquals(2, extractObjectIds(second).size());

        Object afterClose = advanceDelete(cmd, cursorId);
        assertNoSuchCursor(cursorId, afterClose);

        assertEquals(0, queryAll(cmd).size());
    }

    @Test
    void shouldCloseDeleteCursorWhenCloseArgumentIsGiven() {
        // Behavior: With CLOSE, BUCKET.DELETE deletes the first batch, returns cursor_id -1, leaves
        // no cursor in the session, and does not touch the remaining documents.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        insertDocumentsAndGetObjectIds(identicalDocuments(20));

        Object msg = deleteWithArgs(cmd, "{}", BucketQueryArgs.Builder.batch(5).close());
        assertEquals(-1, extractCursorId(msg));
        assertEquals(5, extractObjectIds(msg).size());

        ByteBuf cursorsBuf = Unpooled.buffer();
        cmd.cursors("DELETE").encode(cursorsBuf);
        Object cursors = runCommand(channel, cursorsBuf);
        assertInstanceOf(MapRedisMessage.class, cursors);
        MapRedisMessage deleteCursors = (MapRedisMessage) findInMapMessage((MapRedisMessage) cursors, "DELETE");
        assertTrue(deleteCursors.children().isEmpty());

        assertEquals(15, queryAll(cmd).size());
    }

    @Test
    void shouldCloseDeleteCursorWhenCloseArgumentIsGiven_RESP2() {
        // Behavior: With CLOSE, BUCKET.DELETE in RESP2 mode returns cursor_id -1 and the deleted ids.
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP2);

        insertDocumentsAndGetObjectIds(identicalDocuments(20));

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{}", BucketQueryArgs.Builder.batch(5).close()).encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(ArrayRedisMessage.class, msg);

        ArrayRedisMessage response = (ArrayRedisMessage) msg;
        assertEquals(-1, ((IntegerRedisMessage) response.children().get(0)).value());
        assertEquals(5, ((ArrayRedisMessage) response.children().get(1)).children().size());
    }

    @Test
    void shouldDeleteWidenedInt32DocumentAndCleanUpInt64IndexEntry() {
        // Behavior: Deleting a document whose INT32 value was widened to INT64 at insert-time
        // correctly removes the widened index entry and decrements cardinality.
        SingleFieldIndexDefinition indexDefinition = TestIndexDefinitions.singleField(
                "age-index", "age", BsonType.INT64, false);
        createIndexThenWaitForReadiness(indexDefinition);

        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 35}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 45}")
        );
        insertDocumentsAndGetObjectIds(testDocuments);

        SingleFieldIndex index = metadata.singleFieldIndexes().getIndex(indexDefinition.selector(), IndexSelectionPolicy.READ);
        assertNotNull(index);

        // Precondition: 3 widened index entries, cardinality 3
        assertEquals(3, fetchAllIndexedEntries(index.subspace()).size(),
                "Should have 3 index entries before delete");
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(3L, stats.cardinality(), "Cardinality should be 3 before delete");
        }

        // Delete documents with age > 30 (Bob and Charlie)
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$gt\": 30}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(2, deletedObjectIds.size(), "Should have deleted 2 documents with age > 30");

        // Post-deletion: 1 index entry remains (Alice, age=25 widened to 25L)
        List<KeyValue> remainingEntries = fetchAllIndexedEntries(index.subspace());
        assertEquals(1, remainingEntries.size(), "Should have 1 index entry after delete");

        Tuple unpackedIndex = index.subspace().unpack(remainingEntries.get(0).getKey());
        assertEquals(25L, unpackedIndex.get(1),
                "Remaining widened INT32 value 25 should be stored as Long 25L");

        // Cardinality should be 1
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(1L, stats.cardinality(), "Cardinality should be 1 after deleting 2 documents");
        }

        // Only Alice should remain
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(1, entries.size());
            assertEquals("Alice", BsonHelper.getString(entries.getFirst(), "name"));
        }
    }

    @Test
    void shouldDeleteWidenedInt32DocumentAndCleanUpDoubleIndexEntry() {
        // Behavior: Deleting a document whose INT32 value was widened to DOUBLE at insert-time
        // correctly removes the widened index entry and decrements cardinality.
        SingleFieldIndexDefinition indexDefinition = TestIndexDefinitions.singleField(
                "score-index", "score", BsonType.DOUBLE, false);
        createIndexThenWaitForReadiness(indexDefinition);

        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"score\": 100}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"score\": 200}")
        );
        insertDocumentsAndGetObjectIds(testDocuments);

        SingleFieldIndex index = metadata.singleFieldIndexes().getIndex(indexDefinition.selector(), IndexSelectionPolicy.READ);
        assertNotNull(index);

        // Precondition: 2 widened index entries, cardinality 2
        assertEquals(2, fetchAllIndexedEntries(index.subspace()).size(),
                "Should have 2 index entries before delete");
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(2L, stats.cardinality(), "Cardinality should be 2 before delete");
        }

        // Delete Bob via non-indexed field (full-scan path)
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"name\": \"Bob\"}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(1, deletedObjectIds.size(), "Should have deleted 1 document");

        // Post-deletion: 1 index entry remains (Alice, score=100 widened to 100.0)
        List<KeyValue> remainingEntries = fetchAllIndexedEntries(index.subspace());
        assertEquals(1, remainingEntries.size(), "Should have 1 index entry after delete");

        Tuple unpackedIndex = index.subspace().unpack(remainingEntries.get(0).getKey());
        Object actualIndexValue = unpackedIndex.get(1);
        assertInstanceOf(Double.class, actualIndexValue,
                "Remaining widened value should be stored as Double");
        assertEquals(100.0, actualIndexValue,
                "Remaining widened INT32 value 100 should be stored as Double 100.0");

        // Cardinality should be 1
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(1L, stats.cardinality(), "Cardinality should be 1 after deleting 1 document");
        }
    }

    // Vector Index Tests

    @Test
    void shouldDeleteWidenedInt32DocumentViaInt64IndexRangeScan() {
        // Behavior: DELETE with INT32 range predicate on INT64 index uses IndexPredicateResolver
        // widening to find and delete widened documents via index range scan.
        SingleFieldIndexDefinition indexDefinition = TestIndexDefinitions.singleField(
                "age-index", "age", BsonType.INT64, false);
        createIndexThenWaitForReadiness(indexDefinition);

        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 20}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 30}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 40}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Diana\", \"age\": 50}")
        );
        insertDocumentsAndGetObjectIds(testDocuments);

        SingleFieldIndex index = metadata.singleFieldIndexes().getIndex(indexDefinition.selector(), IndexSelectionPolicy.READ);
        assertNotNull(index);

        // Precondition: 4 widened index entries, cardinality 4
        assertEquals(4, fetchAllIndexedEntries(index.subspace()).size(),
                "Should have 4 index entries before delete");
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(4L, stats.cardinality(), "Cardinality should be 4 before delete");
        }

        // Delete with INT32 range predicate. IndexPredicateResolver must widen 40 to BsonInt64(40)
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$gte\": 40}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(2, deletedObjectIds.size(), "Should have deleted 2 documents with age >= 40");

        // Post-deletion: 2 index entries remain (20L and 30L)
        List<KeyValue> remainingEntries = fetchAllIndexedEntries(index.subspace());
        assertEquals(2, remainingEntries.size(), "Should have 2 index entries after delete");

        Set<Object> remainingValues = new HashSet<>();
        for (KeyValue kv : remainingEntries) {
            Tuple unpacked = index.subspace().unpack(kv.getKey());
            remainingValues.add(unpacked.get(1));
        }
        assertEquals(Set.of(20L, 30L), remainingValues,
                "Remaining index entries should be widened values 20L and 30L");

        // Cardinality should be 2
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(2L, stats.cardinality(), "Cardinality should be 2 after deleting 2 documents");
        }

        // Only Alice and Bob should remain
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(2, entries.size());

            Set<String> remainingNames = new HashSet<>();
            for (BsonDocument doc : entries) {
                remainingNames.add(BsonHelper.getString(doc, "name"));
            }
            assertEquals(Set.of("Alice", "Bob"), remainingNames);
        }
    }

    @Test
    void shouldDeleteAllWidenedInt32DocumentsAndResetInt64IndexCardinalityToZero() {
        // Behavior: Deleting all documents whose INT32 values were widened to INT64 at insert-time
        // removes every index entry and resets cardinality to zero.
        SingleFieldIndexDefinition indexDefinition = TestIndexDefinitions.singleField(
                "age-index", "age", BsonType.INT64, false);
        createIndexThenWaitForReadiness(indexDefinition);

        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 20}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 30}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 40}")
        );
        insertDocumentsAndGetObjectIds(testDocuments);

        SingleFieldIndex index = metadata.singleFieldIndexes().getIndex(indexDefinition.selector(), IndexSelectionPolicy.READ);
        assertNotNull(index);

        // Precondition: 3 widened index entries, cardinality 3
        assertEquals(3, fetchAllIndexedEntries(index.subspace()).size(),
                "Should have 3 index entries before delete");
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(3L, stats.cardinality(), "Cardinality should be 3 before delete");
        }

        // Delete all documents
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(3, deletedObjectIds.size(), "Should have deleted all 3 documents");

        // Post-deletion: 0 index entries, cardinality 0
        assertEquals(0, fetchAllIndexedEntries(index.subspace()).size(),
                "Should have 0 index entries after deleting all documents");

        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), indexDefinition.id());
            assertEquals(0L, stats.cardinality(), "Cardinality should be 0 after deleting all documents");
        }

        // Bucket should be empty
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(0, entries.size(), "Bucket should be empty after delete all");
        }
    }

    @Test
    void shouldMatchInt32DocumentFieldWithInt64PredicateDuringDelete() {
        // Behavior: PredicateEvaluator cross-type widening matches INT32 document field with INT64
        // predicate during full-scan DELETE (no index).
        List<byte[]> testDocuments = Arrays.asList(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\", \"age\": 25}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\", \"age\": 35}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Charlie\", \"age\": 42}")
        );
        insertDocumentsAndGetObjectIds(testDocuments);

        // Delete with INT64 predicate matching INT32 document field
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        List<ObjectId> deletedObjectIds;
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(TEST_BUCKET, "{\"age\": {\"$eq\": {\"$numberLong\": \"42\"}}}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);
            deletedObjectIds = extractObjectIds(msg);
        }

        assertEquals(1, deletedObjectIds.size(), "Should have deleted 1 document");

        // Verify remaining documents: Alice and Bob
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(TEST_BUCKET, "{}").encode(buf);
            Object msg = runCommand(channel, buf);
            assertInstanceOf(MapRedisMessage.class, msg);

            List<BsonDocument> entries = extractEntries(msg);
            assertEquals(2, entries.size(), "Should have 2 remaining documents");

            Set<String> remainingNames = new HashSet<>();
            for (BsonDocument doc : entries) {
                remainingNames.add(BsonHelper.getString(doc, "name"));
            }
            assertEquals(Set.of("Alice", "Bob"), remainingNames);

            for (BsonDocument doc : entries) {
                int age = BsonHelper.getInteger(doc, "age");
                assertTrue(age == 25 || age == 35,
                        "Remaining document should have age 25 or 35, but was: " + age);
            }
        }
    }

    private BucketMetadata createBucketWithVectorIndex() {
        createBucket(VECTOR_BUCKET, List.of(TEST_SHARD_ID), VECTOR_INDEX_JSON);
        return getBucketMetadata(VECTOR_BUCKET);
    }

    private void insertIntoVectorBucket(byte[]... docs) {
        BucketCommandBuilder<byte[], byte[]> cmd = new BucketCommandBuilder<>(ByteArrayCodec.INSTANCE);
        ByteBuf buf = Unpooled.buffer();
        cmd.insert(VECTOR_BUCKET, docs).encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(ArrayRedisMessage.class, msg);
    }

    private List<KeyValue> fetchAllIndexedEntries(DirectorySubspace indexSubspace) {
        byte[] prefix = indexSubspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue()));
        KeySelector begin = KeySelector.firstGreaterOrEqual(prefix);
        KeySelector end = KeySelector.firstGreaterOrEqual(ByteArrayUtil.strinc(prefix));

        try (Transaction tr = context.getTransactionManager().create()) {
            return tr.getRange(begin, end).asList().join();
        }
    }

    @Test
    void shouldDropVectorIndexEntriesOnDelete() {
        // Behavior: Deleting documents with vector fields removes the corresponding vector index entries from FDB.
        BucketMetadata metadata = createBucketWithVectorIndex();

        insertIntoVectorBucket(
                BSONUtil.jsonToDocumentThenBytes("{\"age\": 25, \"embedding\": [0.1, 0.2, 0.3]}"),
                BSONUtil.jsonToDocumentThenBytes("{\"age\": 35, \"embedding\": [0.4, 0.5, 0.6]}"),
                BSONUtil.jsonToDocumentThenBytes("{\"age\": 45, \"embedding\": [0.7, 0.8, 0.9]}")
        );

        VectorIndex vectorIndex = metadata.vectorIndexes().getIndexBySelector("embedding", IndexSelectionPolicy.ALL);
        assertEquals(3, fetchAllIndexedEntries(vectorIndex.subspace()).size(), "Should have 3 vector index entries before delete");

        // Delete docs where age > 30 (should match 2 docs)
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(VECTOR_BUCKET, "{\"age\": {\"$gt\": 30}}").encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(MapRedisMessage.class, msg);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(2, deletedIds.size(), "Should have deleted 2 documents");

        List<KeyValue> remaining = fetchAllIndexedEntries(vectorIndex.subspace());
        assertEquals(1, remaining.size(), "Should have 1 vector index entry remaining");
    }

    @Test
    void shouldDropVectorIndexEntriesAndUpdateCardinality() {
        // Behavior: Deleting all documents with vector fields decrements vector index cardinality to zero.
        BucketMetadata metadata = createBucketWithVectorIndex();

        insertIntoVectorBucket(
                BSONUtil.jsonToDocumentThenBytes("{\"label\": \"a\", \"embedding\": [0.1, 0.2, 0.3]}"),
                BSONUtil.jsonToDocumentThenBytes("{\"label\": \"b\", \"embedding\": [0.4, 0.5, 0.6]}"),
                BSONUtil.jsonToDocumentThenBytes("{\"label\": \"c\", \"embedding\": [0.7, 0.8, 0.9]}")
        );

        VectorIndex vectorIndex = metadata.vectorIndexes().getIndexBySelector("embedding", IndexSelectionPolicy.ALL);
        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), vectorIndex.definition().id());
            assertEquals(3L, stats.cardinality(), "Cardinality should be 3 before delete");
        }

        // Delete all docs
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(VECTOR_BUCKET, "{}").encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(MapRedisMessage.class, msg);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(3, deletedIds.size(), "Should have deleted all 3 documents");

        try (Transaction tr = context.getTransactionManager().create()) {
            IndexStatistics stats = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), vectorIndex.definition().id());
            assertEquals(0L, stats.cardinality(), "Cardinality should be 0 after deleting all documents");
        }
    }

    // Collation tests

    @Test
    void shouldNotAffectVectorIndexWhenDeletedDocHasNoVectorField() {
        // Behavior: Deleting a document that has no vector field leaves the vector index entries intact.
        BucketMetadata metadata = createBucketWithVectorIndex();

        insertIntoVectorBucket(
                BSONUtil.jsonToDocumentThenBytes("{\"type\": \"with-vector\", \"embedding\": [0.1, 0.2, 0.3]}"),
                BSONUtil.jsonToDocumentThenBytes("{\"type\": \"no-vector\"}")
        );

        VectorIndex vectorIndex = metadata.vectorIndexes().getIndexBySelector("embedding", IndexSelectionPolicy.ALL);
        assertEquals(1, fetchAllIndexedEntries(vectorIndex.subspace()).size(), "Should have 1 vector index entry");

        // Delete the doc without embedding
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(VECTOR_BUCKET, "{\"type\": \"no-vector\"}").encode(buf);
        Object msg = runCommand(channel, buf);
        assertInstanceOf(MapRedisMessage.class, msg);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(1, deletedIds.size(), "Should have deleted 1 document");

        assertEquals(1, fetchAllIndexedEntries(vectorIndex.subspace()).size(), "Vector index entry should still exist");
    }

    @Test
    void shouldDeleteWithTurkishCollation() {
        // Behavior: DELETE with Turkish PRIMARY collation matches i and İ as equivalent.
        insertDocumentsAndGetObjectIds(List.of(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"istanbul\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"\u0130stanbul\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"ankara\"}")
        ));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{\"name\": {\"$eq\": \"\u0130stanbul\"}}",
                BucketQueryArgs.Builder.collation("{\"locale\": \"tr\", \"strength\": 1}")).encode(buf);
        Object msg = runCommand(channel, buf);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(2, deletedIds.size());

        ByteBuf queryBuf = Unpooled.buffer();
        cmd.query(TEST_BUCKET, "{}").encode(queryBuf);
        Object queryMsg = runCommand(channel, queryBuf);
        List<BsonDocument> remaining = extractEntries(queryMsg);
        assertEquals(1, remaining.size());
        assertEquals("ankara", BsonHelper.getString(remaining.getFirst(), "name"));
    }

    @Test
    void shouldDeleteWithFrenchSecondaryCollation() {
        // Behavior: DELETE with French SECONDARY collation is case-insensitive but accent-sensitive.
        insertDocumentsAndGetObjectIds(List.of(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"cafe\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Cafe\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"caf\u00e9\"}")
        ));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{\"name\": {\"$eq\": \"cafe\"}}",
                BucketQueryArgs.Builder.collation("{\"locale\": \"fr\", \"strength\": 2}")).encode(buf);
        Object msg = runCommand(channel, buf);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(2, deletedIds.size());

        ByteBuf queryBuf = Unpooled.buffer();
        cmd.query(TEST_BUCKET, "{}").encode(queryBuf);
        Object queryMsg = runCommand(channel, queryBuf);
        List<BsonDocument> remaining = extractEntries(queryMsg);
        assertEquals(1, remaining.size());
        assertEquals("caf\u00e9", BsonHelper.getString(remaining.getFirst(), "name"));
    }

    @Test
    void shouldDeleteWithCollationOverridingBucket() {
        // Behavior: Query-level collation overrides bucket-level collation for DELETE.
        createBucketWithCollation(COLLATION_BUCKET, "{\"locale\": \"en\", \"strength\": 1}");

        insertDocumentsIntoBucket(COLLATION_BUCKET, List.of(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"cafe\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Cafe\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"caf\u00e9\"}")
        ));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(COLLATION_BUCKET, "{\"name\": {\"$eq\": \"cafe\"}}",
                BucketQueryArgs.Builder.collation("{\"locale\": \"fr\", \"strength\": 3}")).encode(buf);
        Object msg = runCommand(channel, buf);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(1, deletedIds.size());

        ByteBuf queryBuf = Unpooled.buffer();
        cmd.query(COLLATION_BUCKET, "{}").encode(queryBuf);
        Object queryMsg = runCommand(channel, queryBuf);
        List<BsonDocument> remaining = extractEntries(queryMsg);
        assertEquals(2, remaining.size());
    }

    @Test
    void shouldDeleteWithNoCollationPreservingBehavior() {
        // Behavior: DELETE without COLLATION uses binary comparison (exact match only).
        insertDocumentsAndGetObjectIds(List.of(
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"istanbul\"}"),
                BSONUtil.jsonToDocumentThenBytes("{\"name\": \"\u0130stanbul\"}")
        ));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        switchProtocol(cmd, RESPVersion.RESP3);

        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{\"name\": {\"$eq\": \"\u0130stanbul\"}}").encode(buf);
        Object msg = runCommand(channel, buf);

        List<ObjectId> deletedIds = extractObjectIds(msg);
        assertEquals(1, deletedIds.size());

        ByteBuf queryBuf = Unpooled.buffer();
        cmd.query(TEST_BUCKET, "{}").encode(queryBuf);
        Object queryMsg = runCommand(channel, queryBuf);
        List<BsonDocument> remaining = extractEntries(queryMsg);
        assertEquals(1, remaining.size());
        assertEquals("istanbul", BsonHelper.getString(remaining.getFirst(), "name"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("duplicateArguments")
    void shouldRejectDuplicateArguments(String name, List<String> rawArgs, String expectedError) {
        // Behavior: BUCKET.DELETE rejects a keyword argument that appears more than once.
        Object response = runRaw(channel, BucketCommandBuilder.CommandType.BUCKET_DELETE, rawArgs);

        assertInstanceOf(ErrorRedisMessage.class, response);
        assertEquals(expectedError, ((ErrorRedisMessage) response).content());
    }

    @Test
    void shouldDeleteInGivenNamespace() {
        // Behavior: NAMESPACE runs the delete in the given namespace. Documents in the session's
        // current namespace stay untouched.
        insertDocumentsIntoBucket(TEST_BUCKET, List.of(TEST_DOCUMENT));
        String otherNamespace = newNamespaceWithBucket(TEST_BUCKET, List.of(TEST_DOCUMENT));
        useRESP3();

        BucketQueryArgs args = BucketQueryArgs.Builder.namespace(otherNamespace);
        assertEquals(1, extractObjectIds(run(bucketCmd.delete(TEST_BUCKET, "{}", args))).size());

        assertEquals(0, extractEntries(run(bucketCmd.query(TEST_BUCKET, "{}", args))).size());
        assertEquals(1, countDocuments(bucketCmd));
    }

    @Test
    void shouldAdvanceDeleteCursorInGivenNamespace() {
        // Behavior: a delete cursor opened with NAMESPACE keeps that namespace for BUCKET.ADVANCE.
        String otherNamespace = newNamespaceWithBucket(TEST_BUCKET, makeDummyDocument(2));
        useRESP3();

        Object response = run(bucketCmd.delete(TEST_BUCKET, "{}", BucketQueryArgs.Builder.namespace(otherNamespace).batch(1)));
        assertEquals(1, extractObjectIds(response).size());

        Object advanced = run(bucketCmd.advanceDelete(extractCursorId(response)));
        assertEquals(1, extractObjectIds(advanced).size());

        Object remaining = run(bucketCmd.query(TEST_BUCKET, "{}", BucketQueryArgs.Builder.namespace(otherNamespace)));
        assertEquals(0, extractEntries(remaining).size());
    }

    @Test
    void shouldRejectDeleteWhenNamespaceDoesNotExist() {
        // Behavior: NAMESPACE with an unknown namespace returns NOSUCHNAMESPACE.
        assertNoSuchNamespace(run(bucketCmd.delete(TEST_BUCKET, "{}", BucketQueryArgs.Builder.namespace(MISSING_NAMESPACE))));
    }

    @Test
    void shouldRejectInvalidNamespaceArgument() {
        // Behavior: BUCKET.DELETE rejects NAMESPACE without a value and a repeated NAMESPACE.
        assertErrorReply("ERR NAMESPACE argument must be followed by a namespace",
                runRaw(channel, BucketCommandBuilder.CommandType.BUCKET_DELETE, List.of("test-bucket", "{}", "NAMESPACE")));
        assertErrorReply("ERR Duplicate argument: 'NAMESPACE'",
                runRaw(channel, BucketCommandBuilder.CommandType.BUCKET_DELETE,
                        List.of("test-bucket", "{}", "NAMESPACE", "a", "NAMESPACE", "b")));
    }

    @Test
    void shouldRejectDeleteWhenMemberIsStandby() throws Exception {
        // Behavior: BUCKET.DELETE returns a REJECT error with the shard id and the primary's address
        // when this member is a standby of the bucket's shard, even without a vector index.
        insertRaw("{\"name\": \"Alice\"}");

        Member primary = createMemberWithEphemeralPort();
        Member standby = context.getMember();
        RoutingService routing = context.getService(RoutingService.NAME);
        setRoute(routing, TEST_SHARD_ID, new Route(primary, Set.of(standby), ShardStatus.READWRITE));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{}").encode(buf);

        Object response = runCommand(channel, buf);
        assertInstanceOf(ErrorRedisMessage.class, response);
        String content = ((ErrorRedisMessage) response).content();
        assertEquals("REJECT " + TEST_SHARD_ID + " " + primary.getExternalAddress(), content);
    }

    @Test
    void shouldRejectDeleteWhenMemberIsNotInRoute() throws Exception {
        // Behavior: BUCKET.DELETE returns a REJECT error with the shard id and the primary's address
        // when this member is neither the primary nor a standby of the bucket's shard.
        insertRaw("{\"name\": \"Alice\"}");

        Member primary = createMemberWithEphemeralPort();
        RoutingService routing = context.getService(RoutingService.NAME);
        setRoute(routing, TEST_SHARD_ID, new Route(primary, Set.of(), ShardStatus.READWRITE));

        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        ByteBuf buf = Unpooled.buffer();
        cmd.delete(TEST_BUCKET, "{}").encode(buf);

        Object response = runCommand(channel, buf);
        assertInstanceOf(ErrorRedisMessage.class, response);
        String content = ((ErrorRedisMessage) response).content();
        assertEquals("REJECT " + TEST_SHARD_ID + " " + primary.getExternalAddress(), content);
    }

    @Test
    void shouldDeleteDocumentInsertedInSameTransaction() {
        // Behavior: One transaction inserts Alice and then deletes her. After the commit a query returns
        // no document.
        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        useRESP3();

        assertOK(run(kronotopCmd.begin()));
        assertInstanceOf(ArrayRedisMessage.class, insertRaw("{\"name\": \"Alice\"}"));

        Object deleted = run(bucketCmd.delete(TEST_BUCKET, "{\"name\": \"Alice\"}"));
        if (deleted instanceof ErrorRedisMessage error) {
            fail(error.content());
        }
        assertEquals(1, extractObjectIds(deleted).size());

        assertOK(run(kronotopCmd.commit()));

        assertEquals(0, extractEntries(run(bucketCmd.query(TEST_BUCKET, "{}"))).size());
    }

    @Test
    void shouldDeleteCommittedAndUncommittedDocumentsInSameTransaction() {
        // Behavior: Bob is already committed. One transaction inserts Alice and then deletes every
        // document. After the commit a query returns no document.
        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        useRESP3();

        assertInstanceOf(ArrayRedisMessage.class, insertRaw("{\"name\": \"Bob\"}"));

        assertOK(run(kronotopCmd.begin()));
        assertInstanceOf(ArrayRedisMessage.class, insertRaw("{\"name\": \"Alice\"}"));

        Object deleted = run(bucketCmd.delete(TEST_BUCKET, "{}"));
        assertEquals(2, extractObjectIds(deleted).size());

        assertOK(run(kronotopCmd.commit()));

        assertEquals(0, extractEntries(run(bucketCmd.query(TEST_BUCKET, "{}"))).size());
    }

    @Test
    void shouldLeaveNoDocumentAfterInsertUpdateAndDeleteInSameTransaction() {
        // Behavior: One transaction inserts Alice, sets her age and then deletes her. After the commit a
        // query returns no document and the volume of the shard holds no entry of the bucket.
        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        useRESP3();

        assertOK(run(kronotopCmd.begin()));
        assertInstanceOf(ArrayRedisMessage.class, insertRaw("{\"name\": \"Alice\"}"));

        Object updated = run(bucketCmd.update(TEST_BUCKET, "{\"name\": \"Alice\"}", "{\"$set\": {\"age\": 30}}"));
        assertEquals(1, extractObjectIds(updated).size());

        Object deleted = run(bucketCmd.delete(TEST_BUCKET, "{\"name\": \"Alice\"}"));
        assertEquals(1, extractObjectIds(deleted).size());

        assertOK(run(kronotopCmd.commit()));

        assertEquals(0, extractEntries(run(bucketCmd.query(TEST_BUCKET, "{}"))).size());

        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            VolumeSession session = new VolumeSession(tr, metadata.prefix());
            assertFalse(getShard(TEST_SHARD_ID).volume().getRange(session).iterator().hasNext());
        }
    }

    @Test
    void shouldDeleteDocumentUpsertedInSameTransaction() {
        // Behavior: One transaction upserts Alice and then deletes her. After the commit a query returns
        // no document.
        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        useRESP3();

        assertOK(run(kronotopCmd.begin()));

        Object upserted = run(bucketCmd.update(TEST_BUCKET, "{\"name\": \"Alice\"}", "{\"$set\": {\"age\": 30}, \"upsert\": true}"));
        assertEquals(1, extractObjectIds(upserted).size());

        Object deleted = run(bucketCmd.delete(TEST_BUCKET, "{\"name\": \"Alice\"}"));
        assertEquals(1, extractObjectIds(deleted).size());

        assertOK(run(kronotopCmd.commit()));

        assertEquals(0, extractEntries(run(bucketCmd.query(TEST_BUCKET, "{}"))).size());
    }
}
