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

package com.kronotop.bucket;

import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.BarrierNotSatisfiedException;
import com.kronotop.TransactionalContext;
import com.kronotop.bucket.handlers.BaseBucketHandlerTest;
import com.kronotop.directory.KronotopDirectory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class BucketMetadataVersionBarrierTest extends BaseBucketHandlerTest {

    @BeforeEach
    public void setUp() {
        createBucket(TEST_BUCKET);
    }

    private void writeLastSeenVersion(int shardId, BucketMetadata metadata, long version) {
        List<String> path = KronotopDirectory.kronotop().cluster(context.getClusterName()).metadata()
                .shards().shard(shardId).buckets().lastSeenVersions().toList();
        byte[] value = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(version).array();
        try (Transaction tr = context.getTransactionManager().create()) {
            DirectorySubspace subspace = context.getDirectoryLayer().open(tr, path).join();
            tr.set(subspace.pack(Tuple.from(metadata.uuid())), value);
            tr.commit().join();
        }
    }

    private int findShardOutsideBucket(BucketMetadata metadata) {
        return context.getShardRegistry().getShardIds().stream()
                .filter(shardId -> !metadata.shards().contains(shardId))
                .findFirst()
                .orElseThrow();
    }

    @Test
    void shouldAwaitForTargetVersion() {
        // Behavior: After an update event for the bucket's metadata is committed, the barrier returns
        // once the bucket's shard has seen the current version.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        try (Transaction tr = context.getTransactionManager().create()) {
            TransactionalContext tx = new TransactionalContext(context, tr);
            BucketMetadataUtil.publishBucketMetadataUpdatedEvent(tx, metadata);
            tr.commit().join();
        }

        BucketMetadataVersionBarrier barrier = new BucketMetadataVersionBarrier(context, metadata);
        assertDoesNotThrow(() -> barrier.await(metadata.version(), 10, Duration.ofMillis(500)));
    }

    @Test
    void shouldThrowBarrierNotSatisfiedExceptionForUnreachableVersion() {
        // Behavior: The target version is one no shard can reach. After 3 attempts the barrier throws
        // BarrierNotSatisfiedException, and the message names the bucket and the number of attempts.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        BucketMetadataVersionBarrier barrier = new BucketMetadataVersionBarrier(context, metadata);
        long unreachableVersion = Long.MAX_VALUE;
        int maxAttempts = 3;

        BarrierNotSatisfiedException exception = assertThrows(BarrierNotSatisfiedException.class,
                () -> barrier.await(unreachableVersion, maxAttempts, Duration.ofMillis(100)));

        assertTrue(exception.getMessage().contains("have not received the latest metadata"));
        assertTrue(exception.getMessage().contains("'" + TEST_BUCKET + "'"));
        assertTrue(exception.getMessage().contains("after " + maxAttempts + " attempts"));
    }

    @Test
    void shouldThrowBarrierNotSatisfiedExceptionWithLowAttempts() {
        // Behavior: The target version is far ahead and only one attempt is allowed. The barrier fails
        // right away with BarrierNotSatisfiedException, and the message names the bucket.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);

        BucketMetadataVersionBarrier barrier = new BucketMetadataVersionBarrier(context, metadata);
        long futureVersion = metadata.version() + 1000;

        BarrierNotSatisfiedException exception = assertThrows(BarrierNotSatisfiedException.class,
                () -> barrier.await(futureVersion, 1, Duration.ofMillis(1)));

        assertNotNull(exception.getMessage());
        assertTrue(exception.getMessage().contains("have not received the latest metadata"));
        assertTrue(exception.getMessage().contains("'" + TEST_BUCKET + "'"));
    }

    @Test
    void shouldIgnoreShardsOutsideBucket() {
        // Behavior: The bucket's shard has seen the target version, and a shard outside the bucket has
        // not. The barrier still returns, since it waits only for the bucket's shards.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);
        long targetVersion = metadata.version() + 1;
        writeLastSeenVersion(TEST_SHARD_ID, metadata, targetVersion);

        BucketMetadataVersionBarrier barrier = new BucketMetadataVersionBarrier(context, metadata);
        assertDoesNotThrow(() -> barrier.await(targetVersion, 1, Duration.ofMillis(1)));
    }

    @Test
    void shouldReportOnlyLaggingBucketShard() {
        // Behavior: A shard outside the bucket has seen the target version, and the bucket's shard has
        // not. The barrier fails, and the error lists only the bucket's shard.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);
        long targetVersion = metadata.version() + 1;
        writeLastSeenVersion(findShardOutsideBucket(metadata), metadata, targetVersion);

        BucketMetadataVersionBarrier barrier = new BucketMetadataVersionBarrier(context, metadata);
        BarrierNotSatisfiedException exception = assertThrows(BarrierNotSatisfiedException.class,
                () -> barrier.await(targetVersion, 1, Duration.ofMillis(1)));

        assertTrue(exception.getMessage().startsWith("Shards [" + TEST_SHARD_ID + "]"));
    }
}
