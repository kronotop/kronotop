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

package com.kronotop.volume;

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Removes the tombstones of the volumes this member owns. A tombstone is the entry key left behind
 * when an entry is appended and deleted in the same transaction. Each run removes a limited number
 * of tombstones from every volume, and the next run continues with the rest.
 */
public class TombstonePurgeTask implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TombstonePurgeTask.class);
    private static final int BATCH_SIZE = 1000;

    private final Context context;
    private final VolumeService service;

    public TombstonePurgeTask(Context context, VolumeService service) {
        this.context = context;
        this.service = service;
    }

    @Override
    public void run() {
        for (Volume volume : service.list()) {
            // The scheduler stops a periodic task that throws, so a failure is only logged.
            try {
                if (volume.isClosed() || !service.hasVolumeOwnership(volume)) {
                    continue;
                }
                purge(volume.getSubspace());
            } catch (Exception e) {
                LOGGER.error("Failed to purge the tombstones of volume '{}'", volume.getConfig().name(), e);
            }
        }
    }

    private void purge(VolumeSubspace subspace) {
        try (Transaction tr = context.getTransactionManager().create()) {
            // A snapshot read adds no conflict range, so tombstones recorded during this run do not abort it.
            List<KeyValue> tombstones = tr.snapshot().getRange(subspace.packTombstoneRange(), BATCH_SIZE).asList().join();
            if (tombstones.isEmpty()) {
                return;
            }

            byte[][] entryKeys = new byte[tombstones.size()][];
            List<CompletableFuture<byte[]>> futures = new ArrayList<>(tombstones.size());
            for (int i = 0; i < entryKeys.length; i++) {
                Tuple tombstone = subspace.getDirectorySubspace().unpack(tombstones.get(i).getKey());
                entryKeys[i] = subspace.packEntryKey(Prefix.fromBytes(tombstone.getBytes(1)), tombstone.getVersionstamp(2));
                futures.add(tr.get(entryKeys[i]));
            }

            int purged = 0;
            for (int i = 0; i < entryKeys.length; i++) {
                // The entry key is kept if a later insert wrote a live entry under it.
                if (Arrays.equals(futures.get(i).join(), EntryMetadata.TOMBSTONE)) {
                    tr.clear(entryKeys[i]);
                    purged++;
                }
                tr.clear(tombstones.get(i).getKey());
            }
            tr.commit().join();
            if (purged > 0) {
                LOGGER.debug("Purged {} tombstones", purged);
            }
        }
    }
}
