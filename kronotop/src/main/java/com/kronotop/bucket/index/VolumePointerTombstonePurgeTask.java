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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.Context;
import com.kronotop.bucket.BucketService;
import com.kronotop.cluster.Route;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Removes the volume pointer tombstones of the shards this member is the primary of. A tombstone is
 * the volume pointer left behind in a primary index when a document is inserted and deleted in the
 * same transaction. Each run removes a limited number of tombstones from every shard, and the next
 * run continues with the rest.
 */
public class VolumePointerTombstonePurgeTask implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(VolumePointerTombstonePurgeTask.class);
    private static final int BATCH_SIZE = 1000;

    private final Context context;
    private final BucketService service;

    public VolumePointerTombstonePurgeTask(Context context, BucketService service) {
        this.context = context;
        this.service = service;
    }

    @Override
    public void run() {
        for (int shardId : service.getServiceContext().shards().keySet()) {
            // The scheduler stops a periodic task that throws, so a failure is only logged.
            try {
                Route route = service.findRoute(shardId);
                if (route == null || !route.primary().equals(context.getMember())) {
                    continue;
                }
                purge(PrimaryIndexMaintainer.openTombstoneSubspace(context, shardId));
            } catch (Exception e) {
                LOGGER.error("Failed to purge the volume pointer tombstones of shard {}", shardId, e);
            }
        }
    }

    private void purge(DirectorySubspace tombstoneSubspace) {
        try (Transaction tr = context.getTransactionManager().create()) {
            // A snapshot read adds no conflict range, so tombstones recorded during this run do not abort it.
            List<KeyValue> tombstones = tr.snapshot().getRange(tombstoneSubspace.range(), BATCH_SIZE).asList().join();
            if (tombstones.isEmpty()) {
                return;
            }

            for (KeyValue tombstone : tombstones) {
                Tuple record = tombstoneSubspace.unpack(tombstone.getKey());
                Subspace indexSubspace = new Subspace(record.getBytes(0));
                Versionstamp versionstamp = record.getVersionstamp(1);
                byte[] objectId = record.getBytes(2);

                tr.clear(PrimaryIndexMaintainer.packVolumePointerKey(indexSubspace, versionstamp, objectId));
                tr.clear(PrimaryIndexMaintainer.packVolumePointerBackRefKey(indexSubspace, versionstamp, objectId));
                tr.clear(tombstone.getKey());
            }
            tr.commit().join();
            LOGGER.debug("Purged {} tombstones", tombstones.size());
        }
    }
}
