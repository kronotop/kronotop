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

import com.apple.foundationdb.Transaction;
import com.kronotop.KronotopTestInstance;
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.BucketMetadataUtil;
import com.kronotop.bucket.BucketService;
import com.kronotop.commands.BucketCommandBuilder;
import com.kronotop.commands.BucketCreateArgs;
import com.kronotop.commands.KronotopCommandBuilder;
import com.kronotop.server.Response;
import com.kronotop.server.resp3.ArrayRedisMessage;
import com.kronotop.server.resp3.ErrorRedisMessage;
import com.kronotop.server.resp3.SimpleStringRedisMessage;
import com.kronotop.volume.VolumeSession;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.protocol.Command;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class BucketMultiNodeDeleteTest extends BaseBucketMultiNodeTest {

    @Override
    protected boolean runWithTCPServer() {
        return true;
    }

    @Test
    void shouldDeleteDocumentsAcrossMultipleShards() {
        // Behavior: A DELETE with an empty filter on node2 removes documents from both
        // the local shard (shard 4, owned by node2) and the remote shard (shard 0, owned
        // by node1).

        String bucketName = "multi-shard-delete-bucket";

        // Create a bucket with shards 0 (node1) and 4 (node2)
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.create(bucketName, BucketCreateArgs.Builder.shards(List.of(0, 4))).encode(buf);
            Object response = runCommand(node1.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail(err.content());
            }
            assertInstanceOf(SimpleStringRedisMessage.class, response);
            assertEquals(Response.OK, ((SimpleStringRedisMessage) response).content());
        }

        // Switch node1's channel to RESP3
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.hello(3).encode(buf);
            runCommand(node1.getChannel(), buf);
        }

        // Switch node2's channel to RESP3
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.hello(3).encode(buf);
            runCommand(node2.getChannel(), buf);
        }

        // INSERT {"name": "Alice"} on node1 -> shard 0 (local to node1)
        {
            BucketCommandBuilder<byte[], byte[]> insertCmd = new BucketCommandBuilder<>(ByteArrayCodec.INSTANCE);
            ByteBuf buf = Unpooled.buffer();
            byte[] document = BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Alice\"}");
            insertCmd.insert(bucketName, document).encode(buf);
            Object response = runCommand(node1.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail("INSERT on node1 failed: " + err.content());
            }
            assertInstanceOf(ArrayRedisMessage.class, response);
        }

        // INSERT {"name": "Bob"} on node2 -> shard 4 (local to node2)
        {
            BucketCommandBuilder<byte[], byte[]> insertCmd = new BucketCommandBuilder<>(ByteArrayCodec.INSTANCE);
            ByteBuf buf = Unpooled.buffer();
            byte[] document = BSONUtil.jsonToDocumentThenBytes("{\"name\": \"Bob\"}");
            insertCmd.insert(bucketName, document).encode(buf);
            Object response = runCommand(node2.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail("INSERT on node2 failed: " + err.content());
            }
            assertInstanceOf(ArrayRedisMessage.class, response);
        }

        // DELETE "{}" on node2, should delete both documents across shards
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(bucketName, "{}").encode(buf);
            Object response = runCommand(node2.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail("DELETE on node2 failed: " + err.content());
            }
            List<ObjectId> deletedIds = extractObjectIds(response);
            assertEquals(2, deletedIds.size(), "Expected 2 documents deleted across both shards");
        }

        // QUERY "{}" on node1, should return 0 entries (all data deleted)
        {
            BucketCommandBuilder<String, String> queryCmd = new BucketCommandBuilder<>(StringCodec.UTF8);
            ByteBuf buf = Unpooled.buffer();
            queryCmd.query(bucketName, "{}").encode(buf);
            Object response = runCommand(node1.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail("QUERY on node1 failed: " + err.content());
            }
            List<BsonDocument> entries = extractEntries(response);
            assertEquals(0, entries.size(), "Expected 0 documents after delete");
        }
    }

    @Test
    void shouldDeleteRemoteDocumentAfterInsertingLocalDocumentInSameTransaction() {
        // Behavior: Alice is stored on shard 0, owned by node1. One transaction on node2 inserts Bob into
        // shard 4 and deletes Alice. After the commit the volume of shard 0 holds no entry and a query
        // returns only Bob.

        String bucketName = "insert-then-remote-delete-bucket";
        BucketCommandBuilder<String, String> cmd = new BucketCommandBuilder<>(StringCodec.UTF8);
        expectOK(node1, cmd.create(bucketName, BucketCreateArgs.Builder.shards(List.of(0, 4))));
        switchToRESP3(node1);
        switchToRESP3(node2);

        // Alice and Bob are the first entries of their volumes, so both sit at the same segment position.
        insert(node1, bucketName, "{\"name\": \"Alice\"}");

        KronotopCommandBuilder<String, String> kronotopCmd = new KronotopCommandBuilder<>(StringCodec.ASCII);
        expectOK(node2, kronotopCmd.begin());
        insert(node2, bucketName, "{\"name\": \"Bob\"}");
        {
            ByteBuf buf = Unpooled.buffer();
            cmd.delete(bucketName, "{\"name\": \"Alice\"}").encode(buf);
            Object response = runCommand(node2.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail(err.content());
            }
            assertEquals(1, extractObjectIds(response).size());
        }
        expectOK(node2, kronotopCmd.commit());

        try (Transaction tr = node1.getContext().getFoundationDB().createTransaction()) {
            String namespace = node1.getContext().getConfig().getString("default_namespace");
            BucketMetadata metadata = BucketMetadataUtil.open(node1.getContext(), tr, namespace, bucketName);
            BucketService bucketService = node1.getContext().getService(BucketService.NAME);
            VolumeSession session = new VolumeSession(tr, metadata.prefix());
            assertFalse(bucketService.getShard(0).volume().getRange(session).iterator().hasNext());
        }

        {
            ByteBuf buf = Unpooled.buffer();
            cmd.query(bucketName, "{}").encode(buf);
            Object response = runCommand(node2.getChannel(), buf);
            if (response instanceof ErrorRedisMessage err) {
                fail(err.content());
            }
            List<BsonDocument> entries = extractEntries(response);
            assertEquals(1, entries.size());
            assertEquals("Bob", entries.getFirst().getString("name").getValue());
        }
    }

    private void expectOK(KronotopTestInstance node, Command<String, String, ?> command) {
        ByteBuf buf = Unpooled.buffer();
        command.encode(buf);
        Object response = runCommand(node.getChannel(), buf);
        if (response instanceof ErrorRedisMessage err) {
            fail(err.content());
        }
        assertInstanceOf(SimpleStringRedisMessage.class, response);
        assertEquals(Response.OK, ((SimpleStringRedisMessage) response).content());
    }

    private void switchToRESP3(KronotopTestInstance node) {
        ByteBuf buf = Unpooled.buffer();
        new BucketCommandBuilder<>(StringCodec.UTF8).hello(3).encode(buf);
        runCommand(node.getChannel(), buf);
    }

    private void insert(KronotopTestInstance node, String bucketName, String json) {
        ByteBuf buf = Unpooled.buffer();
        new BucketCommandBuilder<>(ByteArrayCodec.INSTANCE).insert(bucketName, BSONUtil.jsonToDocumentThenBytes(json)).encode(buf);
        Object response = runCommand(node.getChannel(), buf);
        if (response instanceof ErrorRedisMessage err) {
            fail(err.content());
        }
        assertInstanceOf(ArrayRedisMessage.class, response);
    }
}
