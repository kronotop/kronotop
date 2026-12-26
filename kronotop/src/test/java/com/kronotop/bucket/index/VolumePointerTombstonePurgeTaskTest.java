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

package com.kronotop.bucket.index;

import com.apple.foundationdb.Range;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.BucketService;
import com.kronotop.volume.AppendedEntry;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VolumePointerTombstonePurgeTaskTest extends BaseIndexMaintainerTest {

    @BeforeEach
    public void setUp() {
        createBucket(TEST_BUCKET);
    }

    @Test
    void shouldRemoveTombstonedVolumePointersAndTheirRecord() {
        // Behavior: One transaction sets the primary index entry of a document and drops it. The task runs.
        // The primary index holds no volume pointer and no back reference, and the tombstone directory of
        // the shard is empty.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);
        SingleFieldIndex primaryIndex = metadata.singleFieldIndexes().getIndex(PrimaryIndex.SELECTOR, IndexSelectionPolicy.READWRITE);

        setAndDropEntryInSameTransaction(metadata, primaryIndex, new ObjectId(), getAppendedEntries()[0]);

        new VolumePointerTombstonePurgeTask(context, context.getService(BucketService.NAME)).run();

        assertTrue(loadVolumePointerTombstones().isEmpty());
        try (Transaction tr = context.getTransactionManager().create()) {
            for (IndexSubspaceMagic magic : new IndexSubspaceMagic[]{IndexSubspaceMagic.VOLUME_POINTER, IndexSubspaceMagic.VOLUME_POINTER_BACK_REF}) {
                Range range = Range.startsWith(primaryIndex.subspace().pack(Tuple.from(magic.getValue())));
                assertTrue(tr.getRange(range).asList().join().isEmpty());
            }
        }
    }

    @Test
    void shouldKeepVolumePointerOfDocumentInsertedAgain() {
        // Behavior: One transaction sets the primary index entry of a document and drops it. A second
        // transaction sets an entry for the same ObjectId. The task runs. The volume pointer of the
        // document is the versionstamp of the second transaction, and the tombstone directory of the
        // shard is empty.
        BucketMetadata metadata = getBucketMetadata(TEST_BUCKET);
        SingleFieldIndex primaryIndex = metadata.singleFieldIndexes().getIndex(PrimaryIndex.SELECTOR, IndexSelectionPolicy.READWRITE);
        AppendedEntry entry = getAppendedEntries()[0];
        ObjectId objectId = new ObjectId();

        setAndDropEntryInSameTransaction(metadata, primaryIndex, objectId, entry);

        CompletableFuture<byte[]> future;
        try (Transaction tr = context.getTransactionManager().create()) {
            PrimaryIndexMaintainer.setEntry(
                    tr, primaryIndex, metadata, objectId.toByteArray(),
                    new IndexEntry(SHARD_ID, entry.metadataBytes()).encode(), entry.userVersion()
            );
            future = tr.getVersionstamp();
            tr.commit().join();
        }
        Versionstamp expected = Versionstamp.complete(future.join(), entry.userVersion());

        new VolumePointerTombstonePurgeTask(context, context.getService(BucketService.NAME)).run();

        assertTrue(loadVolumePointerTombstones().isEmpty());
        try (Transaction tr = context.getTransactionManager().create()) {
            assertEquals(expected, PrimaryIndexMaintainer.getVolumePointer(tr, primaryIndex, objectId.toByteArray(), metadata));
        }
    }
}
