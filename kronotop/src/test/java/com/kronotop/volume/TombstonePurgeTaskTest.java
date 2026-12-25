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

import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.tuple.Versionstamp;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;

import static org.junit.jupiter.api.Assertions.*;

class TombstonePurgeTaskTest extends BaseVolumeIntegrationTest {

    @Test
    void shouldRemoveTombstonedEntryAndItsRecord() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted in the same transaction. After the
        // task runs, the first entry's key and its tombstone record are gone and the volume still holds the
        // second entry.
        ByteBuffer[] entries = getEntries(2);
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(entries)[0];

        new TombstonePurgeTask(context, service).run();

        assertTrue(loadTombstones().isEmpty());
        try (Transaction tr = context.getTransactionManager().create()) {
            assertNull(tr.get(new VolumeSubspace(subspace).packEntryKey(volumeTestPrefix, key)).join());

            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(entries[1].rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void shouldKeepEntryInsertedOverTombstone() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: An entry is appended and deleted in the same transaction. A later transaction inserts a
        // new entry under its key. After the task runs, the key returns the inserted entry and the tombstone
        // record is gone.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(1))[0];

        ByteBuffer insertedEntry = getEntry();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.insert(session, new VersionstampedEntry(key, insertedEntry));
            tr.commit().join();
        }

        new TombstonePurgeTask(context, service).run();

        assertTrue(loadTombstones().isEmpty());
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertEquals(insertedEntry.rewind(), volume.get(session, key));
        }
    }
}
