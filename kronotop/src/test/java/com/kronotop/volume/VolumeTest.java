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
import com.apple.foundationdb.Range;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.TestUtil;
import com.kronotop.internal.VersionstampUtil;
import com.kronotop.volume.changelog.ChangeLogCoordinate;
import com.kronotop.volume.changelog.ChangeLogEntry;
import com.kronotop.volume.changelog.ChangeLogIterable;
import com.kronotop.volume.handlers.PackedEntry;
import com.kronotop.volume.segment.SegmentAnalysis;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static com.kronotop.volume.SegmentStatsSubspaces.CARDINALITY;
import static com.kronotop.volume.Subspaces.ENTRY_METADATA_SUBSPACE;
import static com.kronotop.volume.Subspaces.ENTRY_SUBSPACE;
import static com.kronotop.volume.Subspaces.SEGMENT_STATS_SUBSPACE;
import static com.kronotop.volume.Subspaces.TOMBSTONE_SUBSPACE;
import static org.junit.jupiter.api.Assertions.*;

class VolumeTest extends BaseVolumeIntegrationTest {

    private List<EntryMetadata> loadEntryMetadata() {
        byte[] begin = volume.getConfig().subspace().pack(Tuple.from(ENTRY_METADATA_SUBSPACE));
        List<EntryMetadata> result = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            for (KeyValue keyValue : tr.getRange(Range.startsWith(begin))) {
                Tuple tuple = volume.getConfig().subspace().unpack(keyValue.getKey());
                result.add(EntryMetadata.decode(tuple.getBytes(1)));
            }
        }
        return result;
    }

    // Returns the keys of the tombstone subspace, unpacked.
    private List<Tuple> loadTombstones() {
        byte[] begin = volume.getConfig().subspace().pack(Tuple.from(TOMBSTONE_SUBSPACE));
        List<Tuple> result = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            for (KeyValue keyValue : tr.getRange(Range.startsWith(begin))) {
                result.add(volume.getConfig().subspace().unpack(keyValue.getKey()));
            }
        }
        return result;
    }

    // Appends the entries and deletes the first one in the same transaction, then returns the keys of all entries.
    private Versionstamp[] appendAndDeleteFirstEntryInSameTransaction(ByteBuffer[] entries) throws IOException {
        AppendResult appendResult;
        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            Versionstamp key = Versionstamp.incomplete(appendResult.getAppendedEntries()[0].userVersion());
            deleteResult = volume.delete(session, key);
            tr.commit().join();
        }
        Versionstamp[] keys = appendResult.getVersionstampedKeys();
        deleteResult.complete();
        return keys;
    }

    private void assertCardinalityAndGarbageBytes(int cardinality, long garbageBytes) {
        try (Transaction tr = context.getTransactionManager().create()) {
            SegmentAnalysis segmentAnalysis = volume.analyze(tr).getFirst();
            assertEquals(cardinality, segmentAnalysis.cardinality());
            assertEquals(garbageBytes, segmentAnalysis.size() - segmentAnalysis.freeBytes() - segmentAnalysis.usedBytes());
        }
    }

    @Test
    void shouldAppendEntriesToVolume() throws IOException {
        ByteBuffer[] entries = getEntries(2);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }
        assertEquals(2, result.getVersionstampedKeys().length);
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenAppendingWithoutEntries() {
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.append(session));
        }
    }

    @Test
    void shouldGetEntriesByVersionstamp() throws IOException {
        ByteBuffer[] entries = getEntries(3);

        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        List<ByteBuffer> retrievedEntries = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (Versionstamp versionstamp : versionstampedKeys) {
                ByteBuffer buffer = volume.get(session, versionstamp);
                retrievedEntries.add(buffer);
            }
        }
        for (int i = 0; i < retrievedEntries.size(); i++) {
            assertEquals(entries[i].rewind(), retrievedEntries.get(i));
        }
    }

    @Test
    void shouldDeleteEntriesAndReturnNullOnGet() throws IOException {
        ByteBuffer[] entries = getEntries(2);
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, versionstampedKeys);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (Versionstamp versionstamp : versionstampedKeys) {
                assertNull(volume.get(session, versionstamp));
            }
        }

        VolumeSession session = new VolumeSession(prefix);
        // EntryMetadata cache
        for (Versionstamp versionstamp : versionstampedKeys) {
            assertNull(volume.get(session, versionstamp));
        }
    }

    @Test
    void shouldDeleteEntryOnceWhenDeletingSameKeyTwice() throws IOException {
        // Behavior: One call deletes the same key twice. The entry is deleted once, so segment cardinality and used bytes drop by one entry.
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(2));
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, key, key);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            SegmentAnalysis segmentAnalysis = volume.analyze(tr).getFirst();
            assertEquals(1, segmentAnalysis.cardinality());
            long garbageBytes = segmentAnalysis.size() - segmentAnalysis.freeBytes() - segmentAnalysis.usedBytes();
            assertEquals(10, garbageBytes); // Deleted 1 item, test entry size is 10.
        }
    }

    @Test
    void shouldDeleteEntryAppendedInSameTransaction() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted in the same transaction. After the
        // commit the volume holds only the second entry.
        ByteBuffer[] entries = getEntries(2);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, entries);
            Versionstamp key = Versionstamp.incomplete(result.getAppendedEntries()[0].userVersion());
            volume.delete(session, key);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(entries[1].rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void shouldReturnNullWhenGettingEntryDeletedInSameTransaction() throws IOException {
        // Behavior: An entry is appended and then deleted in the same transaction. After the commit, reading
        // its key returns null, both with a transaction and through the metadata cache.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(1))[0];

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertNull(volume.get(session, key));
        }

        // A session without a transaction reads the metadata from the cache.
        assertNull(volume.get(new VolumeSession(volumeTestPrefix), key));
    }

    @Test
    void shouldUpdateSegmentStatsWhenDeletingEntryAppendedInSameTransaction() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted in the same transaction. After the
        // commit the segment counts one entry, the deleted entry's bytes are garbage, and one reverse index
        // record is left.
        appendAndDeleteFirstEntryInSameTransaction(getEntries(2));

        assertCardinalityAndGarbageBytes(1, 10); // Deleted 1 item, test entry size is 10.
        assertEquals(1, loadEntryMetadata().size());
    }

    @Test
    void shouldDeleteEntryOnceWhenDeletingEntryAppendedInSameTransactionTwice() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted twice in the same transaction. The
        // entry is deleted once, so segment cardinality and used bytes drop by one entry.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(2));
            Versionstamp key = Versionstamp.incomplete(result.getAppendedEntries()[0].userVersion());
            volume.delete(session, key);
            volume.delete(session, key);
            tr.commit().join();
        }

        assertCardinalityAndGarbageBytes(1, 10); // Deleted 1 item, test entry size is 10.
    }

    @Test
    void shouldSkipDeletingEntryDeletedInSameTransactionAfterCommit() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted in the same transaction. A later
        // transaction deletes the first entry's key again. Segment cardinality and used bytes do not change.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(2))[0];

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.delete(session, key);
            tr.commit().join();
        }

        assertCardinalityAndGarbageBytes(1, 10); // Deleted 1 item, test entry size is 10.
    }

    @Test
    void shouldRecordTombstoneWhenDeletingEntryAppendedInSameTransaction() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted in the same transaction. After the
        // commit the tombstone subspace holds one record with the prefix and the key of the deleted entry.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(2))[0];

        List<Tuple> tombstones = loadTombstones();
        assertEquals(1, tombstones.size());
        assertArrayEquals(volumeTestPrefix.asBytes(), tombstones.getFirst().getBytes(1));
        assertEquals(key, tombstones.getFirst().getVersionstamp(2));
    }

    @Test
    void shouldNotRecordTombstoneWhenDeletingCommittedEntry() throws IOException {
        // Behavior: An entry is appended in one transaction and deleted in a later one. The tombstone subspace
        // stays empty.
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(1));
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.delete(session, key);
            tr.commit().join();
        }

        assertTrue(loadTombstones().isEmpty());
    }

    @Test
    void shouldDeleteEntryUpdatedAfterAppendingInSameTransaction() throws IOException, KeyNotFoundException {
        // Behavior: An entry is appended, updated and then deleted in the same transaction. After the commit
        // the volume holds no entry and no reverse index record.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            Versionstamp key = Versionstamp.incomplete(result.getAppendedEntries()[0].userVersion());
            volume.update(session, new VersionstampedEntry(key, getEntry()));
            volume.delete(session, key);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertFalse(volume.getRange(session).iterator().hasNext());
        }
        assertTrue(loadEntryMetadata().isEmpty());
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenDeletingWithoutKeys() {
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.delete(session));
        }
    }

    @Test
    void shouldUpdateEntriesWithNewValues() throws IOException, KeyNotFoundException {
        Versionstamp[] versionstampedKeys;

        {
            ByteBuffer[] entries = {
                    ByteBuffer.allocate(6).put("foobar".getBytes()).flip(),
                    ByteBuffer.allocate(6).put("barfoo".getBytes()).flip(),
            };
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.append(session, entries);
                tr.commit().join();
            }
            versionstampedKeys = result.getVersionstampedKeys();
        }

        {
            VersionstampedEntry[] entries = new VersionstampedEntry[2];
            entries[0] = new VersionstampedEntry(versionstampedKeys[0], ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip());
            entries[1] = new VersionstampedEntry(versionstampedKeys[1], ByteBuffer.allocate(6).put("BARFOO".getBytes()).flip());
            UpdateResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.update(session, entries);
                tr.commit().join();
            }
            result.complete();

            List<ByteBuffer> retrievedEntries = new ArrayList<>();
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                for (Versionstamp versionstamp : versionstampedKeys) {
                    ByteBuffer buffer = volume.get(session, versionstamp);
                    retrievedEntries.add(buffer);
                }
            }
            for (int i = 0; i < retrievedEntries.size(); i++) {
                assertEquals(entries[i].entry().rewind(), retrievedEntries.get(i));
            }
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenUpdatingWithoutEntries() {
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.update(session));
        }
    }

    @Test
    void shouldThrowEntrySizeExceedsLimitExceptionWhenUpdatingWithOversizedEntry() throws IOException {
        Versionstamp versionstampedKey;

        // First, append a small entry to get a key
        ByteBuffer smallEntry = ByteBuffer.allocate(10).put("small".getBytes()).flip();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, smallEntry);
            tr.commit().join();
            versionstampedKey = result.getVersionstampedKeys()[0];
        }

        ByteBuffer oversizedEntry = randomBytes(Volume.ENTRY_SIZE_LIMIT + 1);
        VersionstampedEntry oversizedPair = new VersionstampedEntry(versionstampedKey, oversizedEntry);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(EntrySizeExceedsLimitException.class, () -> volume.update(session, oversizedPair));
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenUpdatingSameKeyTwice() throws IOException {
        // Behavior: One call updates the same key twice. It fails with IllegalArgumentException.
        Versionstamp key;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            tr.commit().join();
            key = result.getVersionstampedKeys()[0];
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry first = new VersionstampedEntry(key, getEntry());
            VersionstampedEntry second = new VersionstampedEntry(key, getEntry());
            assertThrows(IllegalArgumentException.class, () -> volume.update(session, first, second));
        }
    }

    @Test
    void shouldThrowKeyNotFoundExceptionWhenUpdatingMissingKey() throws IOException {
        // Behavior: The key was appended and then deleted. Updating it fails with KeyNotFoundException.
        Versionstamp key;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            tr.commit().join();
            key = result.getVersionstampedKeys()[0];
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.delete(session, key);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry pair = new VersionstampedEntry(key, getEntry());
            assertThrows(KeyNotFoundException.class, () -> volume.update(session, pair));
        }
    }

    @Test
    void shouldUpdateEntryAppendedInSameTransaction() throws IOException, KeyNotFoundException {
        // Behavior: An entry is appended and then updated in the same transaction. After the commit the
        // volume holds one entry with the updated value.
        ByteBuffer updatedEntry = getEntry();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            Versionstamp key = Versionstamp.incomplete(result.getAppendedEntries()[0].userVersion());
            volume.update(session, new VersionstampedEntry(key, updatedEntry));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(updatedEntry.rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void shouldUpdateByRefEntryAppendedInSameTransaction() throws IOException {
        // Behavior: An entry is appended and then updated by ref in the same transaction. After the commit
        // the volume holds one entry with the updated value.
        ByteBuffer updatedEntry = getEntry();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendedEntry appendedEntry = volume.append(session, getEntries(1)).getAppendedEntries()[0];
            Versionstamp key = Versionstamp.incomplete(appendedEntry.userVersion());
            volume.updateByRef(session, new VolumeEntryUpdate(key, appendedEntry.metadata(), updatedEntry));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(updatedEntry.rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void shouldGetUpdatedEntryAfterUpdatingEntryAppendedInSameTransaction() throws IOException, KeyNotFoundException {
        // Behavior: An entry is appended and then updated in the same transaction. After the commit, reading
        // the entry through the metadata cache returns the updated value.
        ByteBuffer updatedEntry = getEntry();
        AppendResult appendResult;
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(1));
            Versionstamp incompleteKey = Versionstamp.incomplete(appendResult.getAppendedEntries()[0].userVersion());
            updateResult = volume.update(session, new VersionstampedEntry(incompleteKey, updatedEntry));
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];
        updateResult.complete();

        // A session without a transaction reads the metadata from the cache.
        VolumeSession session = new VolumeSession(volumeTestPrefix);
        assertEquals(updatedEntry.rewind(), volume.get(session, key));
    }

    @Test
    void shouldUpdateEntryTwiceAfterAppendingInSameTransaction() throws IOException, KeyNotFoundException {
        // Behavior: An entry is appended and then updated twice in the same transaction. After the commit the
        // volume holds one entry with the second value and one reverse index record.
        ByteBuffer secondEntry = getEntry();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            Versionstamp key = Versionstamp.incomplete(result.getAppendedEntries()[0].userVersion());
            volume.update(session, new VersionstampedEntry(key, getEntry()));
            volume.update(session, new VersionstampedEntry(key, secondEntry));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(secondEntry.rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
        assertEquals(1, loadEntryMetadata().size());
    }

    @Test
    void shouldThrowKeyNotFoundExceptionWhenUpdatingUnknownIncompleteKey() {
        // Behavior: An incomplete key is updated, but the transaction appended no entry. It fails with
        // KeyNotFoundException.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry pair = new VersionstampedEntry(Versionstamp.incomplete(0), getEntry());
            assertThrows(KeyNotFoundException.class, () -> volume.update(session, pair));
        }
    }

    @Test
    void shouldThrowKeyNotFoundExceptionWhenUpdatingEntryDeletedInSameTransaction() throws IOException {
        // Behavior: An entry is appended and then deleted in the same transaction. A later transaction updates
        // its key. The update fails with KeyNotFoundException.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(1))[0];

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry pair = new VersionstampedEntry(key, getEntry());
            assertThrows(KeyNotFoundException.class, () -> volume.update(session, pair));
        }
    }

    @Test
    void shouldFlushWithoutError() {
        ByteBuffer[] entries = getEntries(2);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertDoesNotThrow(() -> volume.append(session, entries));
            tr.commit().join();
        }
        assertDoesNotThrow(() -> volume.flush());
    }

    @Test
    void shouldCloseWithoutError() {
        ByteBuffer[] entries = getEntries(2);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertDoesNotThrow(() -> volume.append(session, entries));
            tr.commit().join();
        }
        assertDoesNotThrow(() -> volume.close());
    }

    @Test
    void shouldReopenVolumeAndRetrieveEntriesAfterClose() throws IOException {
        Versionstamp[] versionstampedKeys;
        ByteBuffer[] entries = getEntries(2);
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.append(session, entries);
                tr.commit().join();
            }
            versionstampedKeys = result.getVersionstampedKeys();
        }

        volume.close();

        {
            Volume reopenedVolume = service.openVolume(volume.getConfig());
            List<ByteBuffer> retrievedEntries = new ArrayList<>();
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                for (Versionstamp versionstamp : versionstampedKeys) {
                    ByteBuffer buffer = reopenedVolume.get(session, versionstamp);
                    retrievedEntries.add(buffer);
                }
            }
            for (int i = 0; i < retrievedEntries.size(); i++) {
                assertEquals(entries[i].rewind(), retrievedEntries.get(i));
            }
        }
    }

    @Test
    void shouldDetermineSegmentWritePositionFromPersistedMetadata() throws IOException {
        byte[] data = new byte[]{0x01, 0x02, 0x03};
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, ByteBuffer.wrap(data));
            tr.commit().join();
        }
        List<SegmentAnalysis> analysis = volume.analyze();
        assertEquals(1, analysis.size());

        volume.close();

        SegmentAnalysis segmentAnalysis = analysis.getFirst();
        long position = SegmentSubspaceUtil.findNextPosition(context, volume.getConfig().subspace(), segmentAnalysis.segmentId());
        assertEquals(data.length, position);
    }

    @Test
    void shouldWriteNewEntriesAfterReopeningVolume() throws IOException {
        List<Versionstamp> versionstampedKeys;

        ByteBuffer[] firstEntries = getEntries(2);
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.append(session, firstEntries);
                tr.commit().join();
            }
            versionstampedKeys = new ArrayList<>(Arrays.stream(result.getVersionstampedKeys()).toList());
        }

        // Flushes all the underlying files.
        volume.close();

        {
            Volume reopenedVolume = service.openVolume(volume.getConfig());

            ByteBuffer[] secondEntries = getEntries(2);
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = reopenedVolume.append(session, secondEntries);
                tr.commit().join();
            }
            versionstampedKeys.addAll(Arrays.stream(result.getVersionstampedKeys()).toList());

            List<ByteBuffer> retrievedEntries = new ArrayList<>();
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                for (Versionstamp versionstamp : versionstampedKeys) {
                    ByteBuffer buffer = reopenedVolume.get(session, versionstamp);
                    retrievedEntries.add(buffer);
                }
            }

            for (int i = 0; i < firstEntries.length; i++) {
                assertEquals(firstEntries[i].rewind(), retrievedEntries.get(i));
            }

            for (int i = 0; i < secondEntries.length; i++) {
                assertEquals(secondEntries[i].rewind(), retrievedEntries.get(i));
            }
        }
    }

    @Test
    void shouldCreateNewSegmentsWhenCapacityReached() throws IOException {
        long bufferSize = 100480;
        long segmentSize = VolumeConfiguration.segmentSize;
        long numIterations = 2 * (segmentSize / bufferSize);

        try (Transaction tr = context.getTransactionManager().create()) {
            for (int i = 1; i <= numIterations; i++) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                volume.append(session, randomBytes((int) bufferSize));
            }
            tr.commit().join();
        }

        assertEquals(2, volume.analyze().size());
    }

    @Test
    void shouldHandleConcurrentAppendsAndRetrieveAllKeys() throws IOException, InterruptedException {
        ConcurrentHashMap<Versionstamp, ByteBuffer> pairs = new ConcurrentHashMap<>();
        int numberOfThreads = Runtime.getRuntime().availableProcessors() * 2;
        int entriesPerThread = 2;
        CountDownLatch countDownLatch = new CountDownLatch(numberOfThreads);

        class AppendRunner implements Runnable {
            private final ByteBuffer[] entries;

            AppendRunner(ByteBuffer[] entries) {
                this.entries = entries;
            }

            @Override
            public void run() {
                AppendResult result;
                try (Transaction tr = context.getTransactionManager().create()) {
                    VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                    result = volume.append(session, entries);
                    tr.commit().join();
                    Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
                    for (int i = 0; i < versionstampedKeys.length; i++) {
                        Versionstamp versionstampedKey = versionstampedKeys[i];
                        pairs.put(versionstampedKey, entries[i]);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                countDownLatch.countDown();
            }
        }

        try (ExecutorService executor = Executors.newFixedThreadPool(numberOfThreads)) {
            for (int i = 0; i < numberOfThreads; i++) {
                AppendRunner appendRunner = new AppendRunner(getEntries(entriesPerThread));
                executor.execute(appendRunner);
            }
            countDownLatch.await();
        }

        assertEquals(numberOfThreads * entriesPerThread, pairs.size());

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (Map.Entry<Versionstamp, ByteBuffer> entry : pairs.entrySet()) {
                ByteBuffer buffer = volume.get(session, entry.getKey());
                assertEquals(entry.getValue().rewind(), buffer);
            }
        }
    }

    @Test
    void shouldAnalyzeSegmentsCorrectly() throws IOException {
        long bufferSize = 100480;
        long segmentSize = VolumeConfiguration.segmentSize;
        long numIterations = 2 * (segmentSize / bufferSize);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (int i = 1; i <= numIterations; i++) {
                volume.append(session, randomBytes((int) bufferSize));
            }
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> segmentAnalysis = volume.analyze(tr);
            assertEquals(2, segmentAnalysis.size());

            int cardinality = 0;
            for (SegmentAnalysis analysis : segmentAnalysis) {
                assertEquals(0.0, analysis.garbagePercentage());
                assertEquals(segmentSize, analysis.size());
                assertEquals(analysis.freeBytes(), analysis.size() - analysis.usedBytes());
                assertTrue(analysis.cardinality() > 0);
                cardinality += analysis.cardinality();
            }
            assertEquals(numIterations, cardinality);
        }
    }

    @Test
    void shouldAnalyzeEmptyWritableSegment() {
        // Behavior: A fresh volume with no appends has one writable segment
        // with zero cardinality, zero usedBytes, and full freeBytes.
        List<SegmentAnalysis> analysis = volume.analyze();
        assertEquals(1, analysis.size());

        SegmentAnalysis segmentAnalysis = analysis.getFirst();
        assertEquals(0, segmentAnalysis.cardinality());
        assertEquals(0, segmentAnalysis.usedBytes());
        assertEquals(segmentAnalysis.size(), segmentAnalysis.freeBytes());
        assertEquals(0.0, segmentAnalysis.garbagePercentage());
    }

    @Test
    void shouldAnalyzeSingleWritableSegment() throws IOException {
        // Behavior: After a single small append, analyze returns exactly one segment
        // with correct cardinality, usedBytes, freeBytes, and zero garbage.
        byte[] data = new byte[]{1, 2, 3, 4, 5};
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, ByteBuffer.wrap(data));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            assertEquals(1, analysis.size());

            SegmentAnalysis segmentAnalysis = analysis.getFirst();
            assertEquals(1, segmentAnalysis.cardinality());
            assertEquals(data.length, segmentAnalysis.usedBytes());
            assertEquals(segmentAnalysis.size() - data.length, segmentAnalysis.freeBytes());
            assertEquals(0.0, segmentAnalysis.garbagePercentage());
        }
    }

    @Test
    void shouldReportCorrectUsedBytesAcrossMultipleSegments() throws IOException {
        // Behavior: Total usedBytes across all segments equals the sum of bytes actually written.
        long bufferSize = 100480;
        long segmentSize = VolumeConfiguration.segmentSize;
        long numIterations = 2 * (segmentSize / bufferSize);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (int i = 1; i <= numIterations; i++) {
                volume.append(session, randomBytes((int) bufferSize));
            }
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> segmentAnalysis = volume.analyze(tr);
            assertEquals(2, segmentAnalysis.size());

            long totalUsedBytes = segmentAnalysis.stream().mapToLong(SegmentAnalysis::usedBytes).sum();
            assertEquals(numIterations * bufferSize, totalUsedBytes);
        }
    }

    @Test
    void shouldCalculateGarbagePercentageAfterDeletingEntries() throws IOException {
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(10));
            tr.commit().join();
        }

        DeleteResult deleteResult;
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();
        Versionstamp[] keys = Arrays.copyOfRange(versionstampedKeys, 3, 7);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, keys);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            SegmentAnalysis segmentAnalysis = analysis.getFirst();
            assertTrue(segmentAnalysis.garbagePercentage() > 0);
            long garbageBytes = segmentAnalysis.size() - segmentAnalysis.freeBytes() - segmentAnalysis.usedBytes();
            assertEquals(40, garbageBytes); // We deleted 4 items and the test entry size is 10.
        }
    }

    @Test
    void shouldThrowEntrySizeExceedsLimitExceptionWhenEntryTooLarge() {
        ByteBuffer oversizedEntry = randomBytes(Volume.ENTRY_SIZE_LIMIT + 1);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(EntrySizeExceedsLimitException.class, () -> volume.append(session, oversizedEntry));
        }
    }

    @Test
    void shouldThrowTooManyEntriesExceptionWhenExceedingMaxEntries() {
        ByteBuffer[] entries = getEntries(UserVersion.MAX_VALUE + 1);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(TooManyEntriesException.class, () -> volume.append(session, entries));
        }
    }

    @Test
    void shouldThrowTooManyEntriesExceptionWhenExceedingSessionLimit() throws IOException {
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            int batchSize = UserVersion.MAX_VALUE / 5;
            for (int i = 0; i < 5; i++) {
                ByteBuffer[] entries = getEntries(batchSize);
                volume.append(session, entries);
            }
            ByteBuffer[] entries = getEntries(2);
            assertThrows(TooManyEntriesException.class, () -> volume.append(session, entries));
        }
    }

    @Test
    void shouldUpdateSegmentCardinalityWhenUpdatingEntries() throws IOException, KeyNotFoundException {
        long bufferSize = 100480;
        long segmentSize = VolumeConfiguration.segmentSize;
        long numIterations = 2 * (segmentSize / bufferSize);

        AppendResult result;
        ByteBuffer[] entries = new ByteBuffer[(int) numIterations];
        try (Transaction tr = context.getTransactionManager().create()) {
            for (int i = 1; i <= numIterations; i++) {
                entries[i - 1] = randomBytes((int) bufferSize);
            }
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        VersionstampedEntry[] pairs = new VersionstampedEntry[versionstampedKeys.length];
        try (Transaction tr = context.getTransactionManager().create()) {
            int index = 0;
            for (Versionstamp versionstampedKey : versionstampedKeys) {
                pairs[index] = new VersionstampedEntry(versionstampedKey, randomBytes((int) bufferSize));
                index++;
            }
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            UpdateResult updateResult = volume.update(session, pairs);
            tr.commit().join();
            updateResult.complete();
        }

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        assertEquals(4, segmentAnalysis.size());

        long staleCount = segmentAnalysis.stream().filter(a -> a.cardinality() == 0).count();
        long liveCount = segmentAnalysis.stream().filter(a -> a.cardinality() > 0).count();
        assertEquals(2, staleCount);
        assertEquals(2, liveCount);

        for (SegmentAnalysis analysis : segmentAnalysis) {
            if (analysis.cardinality() > 0) {
                assertEquals(10, analysis.cardinality());
            }
        }
    }

    @Test
    void shouldGetRangeForFullScan() throws IOException {
        ByteBuffer[] entries = getEntries(10);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        assertEquals(10, versionstampedKeys.length);

        Versionstamp[] retrievedKeys = new Versionstamp[10];
        ByteBuffer[] retrievedEntries = new ByteBuffer[10];
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            int index = 0;
            Iterable<VolumeEntry> iterable = volume.getRange(session);
            for (VolumeEntry keyEntry : iterable) {
                retrievedKeys[index] = keyEntry.key();
                retrievedEntries[index] = keyEntry.entry();
                index++;
            }
        }
        assertArrayEquals(versionstampedKeys, retrievedKeys);
        for (int i = 0; i < entries.length; i++) {
            assertEquals(entries[i].flip(), retrievedEntries[i]);
        }
    }

    @Test
    void shouldGetRangeWithLimit() throws IOException {
        ByteBuffer[] entries = getEntries(10);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        assertEquals(10, versionstampedKeys.length);

        int limit = 5;
        Versionstamp[] retrievedKeys = new Versionstamp[limit];
        ByteBuffer[] retrievedEntries = new ByteBuffer[limit];
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            int index = 0;
            Iterable<VolumeEntry> iterable = volume.getRange(session, limit);
            for (VolumeEntry keyEntry : iterable) {
                retrievedKeys[index] = keyEntry.key();
                retrievedEntries[index] = keyEntry.entry();
                index++;
            }
        }

        assertArrayEquals(Arrays.copyOfRange(versionstampedKeys, 0, limit), retrievedKeys);
        for (int i = 0; i < limit; i++) {
            assertEquals(entries[i].flip(), retrievedEntries[i]);
        }
    }

    @Test
    void shouldGetRangeInReverseOrder() throws IOException {
        ByteBuffer[] entries = getEntries(10);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        assertEquals(10, versionstampedKeys.length);

        Versionstamp[] retrievedKeys = new Versionstamp[10];
        ByteBuffer[] retrievedEntries = new ByteBuffer[10];
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            int index = 0;
            Iterable<VolumeEntry> iterable = volume.getRange(session, true);
            for (VolumeEntry keyEntry : iterable) {
                retrievedKeys[index] = keyEntry.key();
                retrievedEntries[index] = keyEntry.entry();
                index++;
            }
        }

        Collections.reverse(Arrays.asList(versionstampedKeys));
        Collections.reverse(Arrays.asList(entries));

        assertArrayEquals(versionstampedKeys, retrievedKeys);
        for (int i = 0; i < 10; i++) {
            assertEquals(entries[i].flip(), retrievedEntries[i]);
        }
    }

    @Test
    void shouldGetRangeWithCustomSelectors() throws IOException {
        ByteBuffer[] entries = getEntries(10);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] expectedKeys = Arrays.copyOfRange(result.getVersionstampedKeys(), 3, 7);
        ByteBuffer[] expectedEntries = new ByteBuffer[expectedKeys.length];

        VolumeSession sessionWithoutTransaction = new VolumeSession(volumeTestPrefix);
        for (int i = 0; i < expectedKeys.length; i++) {
            Versionstamp key = expectedKeys[i];
            ByteBuffer entry = volume.get(sessionWithoutTransaction, key);
            expectedEntries[i] = entry;
        }

        Versionstamp[] retrievedKeys = new Versionstamp[expectedKeys.length];
        ByteBuffer[] retrievedEntries = new ByteBuffer[expectedKeys.length];
        try (Transaction tr = context.getTransactionManager().create()) {
            VersionstampedKeySelector begin = VersionstampedKeySelector.firstGreaterOrEqual(expectedKeys[0]);
            VersionstampedKeySelector end = VersionstampedKeySelector.firstGreaterThan(expectedKeys[expectedKeys.length - 1]);

            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterable<VolumeEntry> iterable = volume.getRange(session, begin, end);
            int index = 0;
            for (VolumeEntry keyEntry : iterable) {
                retrievedKeys[index] = keyEntry.key();
                retrievedEntries[index] = keyEntry.entry();
                index++;
            }
        }

        assertArrayEquals(expectedKeys, retrievedKeys);
        for (int i = 0; i < expectedEntries.length; i++) {
            assertEquals(expectedEntries[i], retrievedEntries[i]);
        }
    }

    @Test
    void shouldIsolatePrefixesCorrectly() throws IOException {
        Prefix prefixOne = new Prefix("one");
        Prefix prefixTwo = new Prefix("two");
        String dataOne = "prefix-one-entry";
        String dataTwo = "prefix-two-entry";

        Versionstamp keyOne;
        Versionstamp keyTwo;

        {
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixOne);
                ByteBuffer entry = ByteBuffer.allocate(dataOne.length()).put(dataOne.getBytes()).flip();
                AppendResult result = volume.append(session, entry);
                tr.commit().join();
                keyOne = result.getVersionstampedKeys()[0];
            }
        }

        {
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixTwo);
                ByteBuffer entry = ByteBuffer.allocate(dataTwo.length()).put(dataTwo.getBytes()).flip();
                AppendResult result = volume.append(session, entry);
                tr.commit().join();
                keyTwo = result.getVersionstampedKeys()[0];
            }
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefixOne);
            ByteBuffer entry = volume.get(session, keyTwo);
            assertNull(entry);

            entry = volume.get(session, keyOne);
            assertNotNull(entry);
            assertEquals(ByteBuffer.wrap(dataOne.getBytes()), entry);
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefixTwo);
            ByteBuffer entry = volume.get(session, keyOne);
            assertNull(entry);

            entry = volume.get(session, keyTwo);
            assertNotNull(entry);
            assertEquals(ByteBuffer.wrap(dataTwo.getBytes()), entry);
        }

        {
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixOne);
                DeleteResult result = volume.delete(session, keyTwo);
                tr.commit().join();
                result.complete();
            }

            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixTwo);
                ByteBuffer entry = volume.get(session, keyTwo);
                assertNotNull(entry);
                assertEquals(ByteBuffer.wrap(dataTwo.getBytes()), entry);
            }
        }
    }

    @Test
    void shouldGetRangeWithPrefixIsolation() throws IOException {
        ByteBuffer[] entries = getEntries(10);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        assertEquals(10, versionstampedKeys.length);

        {
            int index = 0;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                Iterable<VolumeEntry> iterable = volume.getRange(session);
                for (VolumeEntry ignored : iterable) {
                    index++;
                }
            }
            assertEquals(10, index);
        }

        {
            int index = 0;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, new Prefix("test"));
                Iterable<VolumeEntry> iterable = volume.getRange(session);
                for (VolumeEntry ignored : iterable) {
                    index++;
                }
            }
            assertEquals(0, index);
        }
    }

    @Test
    void shouldClearPrefixAndRemoveAllEntries() throws IOException {
        // Behavior: Three entries are appended under one prefix, then clearPrefix runs for that prefix.
        // The entry metadata subspace is empty, the entries cannot be read, and the segment reports
        // zero cardinality and zero used bytes.
        ByteBuffer[] entries = getEntries(3);
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.clearPrefix(session);
            tr.commit().join();
        }

        assertTrue(loadEntryMetadata().isEmpty());

        Versionstamp[] versionstampedKeys = result.getVersionstampedKeys();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (Versionstamp versionstamp : versionstampedKeys) {
                assertNull(volume.get(session, versionstamp));
            }
        }

        // Prefix cleared
        try (Transaction tr = context.getTransactionManager().create()) {
            SegmentAnalysis analysis = volume.analyze(tr).getFirst();
            assertEquals(0, analysis.cardinality());
            assertEquals(0, analysis.usedBytes());
            assertTrue(analysis.size() - analysis.freeBytes() > 0);
        }
    }

    @Test
    void shouldClearOnlySpecificPrefixWhenMultiplePrefixesExist() {
        Prefix prefixOne = new Prefix("prefixOne");
        Prefix prefixTwo = new Prefix("prefixTwo");

        List.of(prefixOne, prefixTwo).forEach((item) -> {
            ByteBuffer[] entries = getEntries(3);
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, item);
                AppendResult result;
                try {
                    result = volume.append(session, entries);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                tr.commit().join();
                result.updateEntryMetadataCache();
            }
        });

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefixOne);
            volume.clearPrefix(session);
            tr.commit().join();
        }

        // prefixOne has cleared
        try (Transaction tr = context.getTransactionManager().create()) {
            SegmentAnalysis analysis = volume.analyze(tr).getFirst();
            assertEquals(3, analysis.cardinality());
            assertTrue(analysis.usedBytes() > 0);
            assertTrue(analysis.size() - analysis.freeBytes() > 0);
        }
    }

    @Test
    void shouldInsertPackedEntries(@TempDir Path dataDir) throws IOException {
        byte[] first = new byte[]{1, 2, 3};
        byte[] second = new byte[]{4, 5, 6};
        ByteBuffer[] entries = {
                ByteBuffer.wrap(first),
                ByteBuffer.wrap(second),
        };
        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        VolumeConfig config = new VolumeConfig(
                volume.getConfig().subspace(),
                volume.getConfig().name(),
                dataDir.toString(),
                volume.getConfig().segmentSize()
        );

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        long segmentId = segmentAnalysis.getFirst().segmentId();

        Volume standby = service.openVolume(config);
        PackedEntry[] packedEntries = new PackedEntry[]{
                new PackedEntry(0, first),
                new PackedEntry(3, second)
        };
        standby.insert(segmentId, packedEntries);
        standby.flush();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefix);
            Versionstamp[] versionstamps = result.getVersionstampedKeys();

            ByteBuffer firstBuffer = standby.get(session, versionstamps[0]);
            assertEquals(ByteBuffer.wrap(first), firstBuffer);

            ByteBuffer secondBuffer = standby.get(session, versionstamps[1]);
            assertEquals(ByteBuffer.wrap(second), secondBuffer);
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenInsertingWithoutEntries() {
        assertThrows(IllegalArgumentException.class, () -> volume.insert(123));
    }

    @Test
    void shouldThrowEntrySizeExceedsLimitExceptionWhenInsertingOversizedEntry() throws IOException {
        byte[] oversizedData = new byte[Volume.ENTRY_SIZE_LIMIT + 1];
        List<SegmentAnalysis> segmentAnalysis = volume.analyze();

        // If no segments exist yet, create one by appending a small entry first
        if (segmentAnalysis.isEmpty()) {
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefix);
                volume.append(session, ByteBuffer.wrap(new byte[]{1}));
                tr.commit().join();
            }
            segmentAnalysis = volume.analyze();
        }

        long segmentId = segmentAnalysis.getFirst().segmentId();
        PackedEntry oversizedEntry = new PackedEntry(0, oversizedData);

        assertThrows(EntrySizeExceedsLimitException.class, () -> volume.insert(segmentId, oversizedEntry));
    }

    @Test
    void shouldHaveReadWriteStatusByDefault() {
        assertEquals(VolumeStatus.READWRITE, volume.getStatus());
    }

    @Test
    void shouldSetAndPersistVolumeStatus() {
        volume.setStatus(VolumeStatus.READONLY);
        assertEquals(VolumeStatus.READONLY, volume.getStatus());

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeStatus status = VolumeMetadataUtil.readVolumeStatus(tr, volume.getSubspace());
            assertEquals(VolumeStatus.READONLY, status);
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionWhenAppendingToReadOnlyVolume() {
        volume.setStatus(VolumeStatus.READONLY);

        ByteBuffer[] entries = getEntries(1);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VolumeReadOnlyException.class, () -> volume.append(session, entries));
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionWhenDeletingFromReadOnlyVolume() throws IOException {
        ByteBuffer[] entries = getEntries(1);
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        volume.setStatus(VolumeStatus.READONLY);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VolumeReadOnlyException.class, () -> volume.delete(session, versionstampedKeys));
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionWhenUpdatingReadOnlyVolume() throws IOException {
        Versionstamp[] versionstampedKeys;

        {
            ByteBuffer[] entries = {
                    ByteBuffer.allocate(6).put("foobar".getBytes()).flip(),
                    ByteBuffer.allocate(6).put("barfoo".getBytes()).flip(),
            };
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.append(session, entries);
                tr.commit().join();
            }
            versionstampedKeys = result.getVersionstampedKeys();
        }


        volume.setStatus(VolumeStatus.READONLY);
        VersionstampedEntry[] entries = new VersionstampedEntry[2];
        entries[0] = new VersionstampedEntry(versionstampedKeys[0], ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip());
        entries[1] = new VersionstampedEntry(versionstampedKeys[1], ByteBuffer.allocate(6).put("BARFOO".getBytes()).flip());
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VolumeReadOnlyException.class, () -> volume.update(session, entries));
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionWhenClearingPrefixOnReadOnlyVolume() throws IOException {
        ByteBuffer[] entries = getEntries(3);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, entries);
            tr.commit().join();
        }

        volume.setStatus(VolumeStatus.READONLY);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VolumeReadOnlyException.class, () -> volume.clearPrefix(session));
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionWhenInsertingToReadOnlyVolume(@TempDir Path dataDir) throws IOException {
        byte[] first = new byte[]{1, 2, 3};
        byte[] second = new byte[]{4, 5, 6};
        ByteBuffer[] entries = {
                ByteBuffer.wrap(first),
                ByteBuffer.wrap(second),
        };
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefix);
            volume.append(session, entries);
            tr.commit().join();
        }

        VolumeConfig config = new VolumeConfig(
                volume.getConfig().subspace(),
                volume.getConfig().name(),
                dataDir.toString(),
                volume.getConfig().segmentSize()
        );

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        long segmentId = segmentAnalysis.getFirst().segmentId();

        Volume standby = service.openVolume(config);
        standby.setStatus(VolumeStatus.READONLY);
        PackedEntry[] packedEntries = new PackedEntry[]{
                new PackedEntry(0, first),
                new PackedEntry(3, second)
        };
        assertThrows(VolumeReadOnlyException.class, () -> standby.insert(segmentId, packedEntries));
    }

    @Test
    void shouldSetAndGetAttributes() {
        volume.setAttribute(VolumeAttributes.SHARD_ID, 1);
        assertEquals(1, volume.getAttribute(VolumeAttributes.SHARD_ID));
    }

    @Test
    void shouldUnsetAttributeAfterSettingIt() {
        volume.setAttribute(VolumeAttributes.SHARD_ID, 1);
        volume.unsetAttribute(VolumeAttributes.SHARD_ID);
        assertNull(volume.getAttribute(VolumeAttributes.SHARD_ID));
    }

    @Test
    void shouldHandleHighConcurrencyAppendsAndRetrieveAll() throws IOException, InterruptedException {
        int PARALLEL_APPENDS = 100;
        ConcurrentHashMap<String, ByteBuffer> expected = new ConcurrentHashMap<>();

        class Append implements Runnable {
            final CountDownLatch latch;

            Append(CountDownLatch latch) {
                this.latch = latch;
            }

            @Override
            public void run() {
                ByteBuffer[] entries = new ByteBuffer[10];
                List<String> values = new ArrayList<>();

                for (int i = 0; i < entries.length; i++) {
                    String value = UUID.randomUUID().toString();
                    values.add(value);
                    entries[i] = ByteBuffer.wrap(value.getBytes());
                }

                try (Transaction tr = context.getTransactionManager().create()) {
                    VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                    AppendResult result = volume.append(session, entries);
                    tr.commit().join();
                    Versionstamp[] keys = result.getVersionstampedKeys();
                    for (int i = 0; i < keys.length; i++) {
                        Versionstamp key = keys[i];
                        expected.put(VersionstampUtil.base32HexEncode(key), ByteBuffer.wrap(values.get(i).getBytes()));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                } finally {
                    latch.countDown();
                }
            }
        }

        CountDownLatch latch = new CountDownLatch(PARALLEL_APPENDS);
        for (int i = 0; i < PARALLEL_APPENDS; i++) {
            Thread.ofVirtual().start(new Append(latch));
        }
        latch.await();

        ConcurrentHashMap<String, ByteBuffer> result = new ConcurrentHashMap<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            for (String key : expected.keySet()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                ByteBuffer buffer = volume.get(session, VersionstampUtil.base32HexDecode(key));
                assertNotNull(buffer);
                result.put(key, buffer);
            }
        }
        assertEquals(expected, result);
    }

    @Test
    void shouldSetNonZeroIdDuringVolumeInitialization() {
        try (Transaction tr = context.getTransactionManager().create()) {
            long volumeId = VolumeMetadataUtil.readVolumeId(tr, new VolumeSubspace(subspace));

            // The initialize() method should have set a non-zero ID during volume construction
            assertNotEquals(0, volumeId, "Volume ID should not be 0 after initialization");

            assertTrue(volumeId != 0, "Volume ID must be set to a non-zero value");
        }
    }

    @Test
    void shouldPreventUnnecessarySegmentCreationWhenReopening() throws IOException {
        // Create initial volume and append data to force segment creation
        ByteBuffer[] initialEntries = getEntries(5);
        List<Long> segmentsAfterInitialAppend;

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, initialEntries);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            List<Long> segmentIds = VolumeMetadataUtil.loadSegmentIds(tr, new VolumeSubspace(volume.getConfig().subspace()));
            segmentsAfterInitialAppend = new ArrayList<>(segmentIds);
        }

        assertFalse(segmentsAfterInitialAppend.isEmpty(), "Initial append should create at least one segment");

        volume.close();

        // Reopen the volume (this calls openSegments in constructor)
        Volume reopenedVolume = service.openVolume(volume.getConfig());

        ByteBuffer[] newEntries = getEntries(3);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            reopenedVolume.append(session, newEntries);
            tr.commit().join();
        }

        List<Long> segmentsAfterReopen;
        try (Transaction tr = context.getTransactionManager().create()) {
            List<Long> segmentIds = VolumeMetadataUtil.loadSegmentIds(tr, new VolumeSubspace(reopenedVolume.getConfig().subspace()));
            segmentsAfterReopen = new ArrayList<>(segmentIds);
        }

        // Verify that openSegments prevented unnecessary segment creation
        // The segment count should be the same unless the existing segment was full
        // In most cases, no new segments should be created for small appends
        assertEquals(segmentsAfterInitialAppend, segmentsAfterReopen);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);

            // Get all data using range scan to verify both old and new data are accessible
            List<ByteBuffer> allRetrievedEntries = new ArrayList<>();
            Iterable<VolumeEntry> iterable = reopenedVolume.getRange(session);
            for (VolumeEntry keyEntry : iterable) {
                allRetrievedEntries.add(keyEntry.entry());
            }

            assertEquals(initialEntries.length + newEntries.length, allRetrievedEntries.size(),
                    "Should be able to read all entries (original + new) after reopen");
        }

        reopenedVolume.close();
    }

    @Test
    void shouldGetSegmentRangeAndRetrieveMultipleEntries() throws IOException {
        byte[] first = new byte[]{1, 2, 3};
        byte[] second = new byte[]{4, 5, 6};
        byte[] third = new byte[]{7, 8, 9};
        ByteBuffer[] entries = {
                ByteBuffer.wrap(first),
                ByteBuffer.wrap(second),
                ByteBuffer.wrap(third)
        };

        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }
        result.updateEntryMetadataCache();

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        long segmentId = segmentAnalysis.getFirst().segmentId();

        SegmentRange[] segmentRanges = new SegmentRange[]{
                new SegmentRange(0, first.length),
                new SegmentRange(first.length, second.length),
                new SegmentRange(first.length + second.length, third.length)
        };

        ByteBuffer[] retrievedEntries = volume.getSegmentRange(segmentId, segmentRanges);

        assertEquals(3, retrievedEntries.length);
        assertEquals(ByteBuffer.wrap(first), retrievedEntries[0]);
        assertEquals(ByteBuffer.wrap(second), retrievedEntries[1]);
        assertEquals(ByteBuffer.wrap(third), retrievedEntries[2]);
    }

    @Test
    void shouldThrowEntryOutOfBoundExceptionWhenSegmentRangeExceedsSize() throws IOException {
        byte[] data = new byte[]{1, 2, 3};
        ByteBuffer[] entries = {ByteBuffer.wrap(data)};

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, prefix);
            volume.append(session, entries);
            tr.commit().join();
        }

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        long segmentId = segmentAnalysis.getFirst().segmentId();
        long segmentSize = segmentAnalysis.getFirst().size();

        SegmentRange[] segmentRanges = new SegmentRange[]{
                new SegmentRange(segmentSize - 10, 20)
        };

        assertThrows(EntryOutOfBoundException.class, () -> volume.getSegmentRange(segmentId, segmentRanges));
    }

    @Test
    void shouldRecordEntriesInChangeLog() throws IOException {
        byte[] first = new byte[]{1, 2, 3};
        byte[] second = new byte[]{4, 5, 6};
        ByteBuffer[] entries = {ByteBuffer.wrap(first), ByteBuffer.wrap(second)};

        AppendResult result;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            result = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstamps = result.getVersionstampedKeys();
        assertEquals(2, versionstamps.length);

        List<SegmentAnalysis> analysis = volume.analyze();

        try (Transaction tr = context.getTransactionManager().create()) {
            Range range = subspace.range(Tuple.from(Subspaces.CHANGELOG_SUBSPACE));
            List<KeyValue> changeLogEntries = tr.getRange(range).asList().join();

            assertEquals(2, changeLogEntries.size());

            long previousLogSeq = -1;
            for (int i = 0; i < changeLogEntries.size(); i++) {
                KeyValue kv = changeLogEntries.get(i);
                Tuple keyTuple = subspace.unpack(kv.getKey());
                Tuple valueTuple = Tuple.fromBytes(kv.getValue());

                long logSeq = keyTuple.getLong(1);
                assertTrue(logSeq > previousLogSeq);
                previousLogSeq = logSeq;

                long rawParentOpKind = keyTuple.getLong(2);
                ParentOperationKind parentOpKind = ParentOperationKind.valueOf((byte) rawParentOpKind);
                assertEquals(ParentOperationKind.LIFECYCLE, parentOpKind);

                long rawOpKind = keyTuple.getLong(3);
                OperationKind opKind = OperationKind.valueOf((byte) rawOpKind);
                assertEquals(OperationKind.APPEND, opKind);

                Versionstamp versionstamp = keyTuple.getVersionstamp(4);
                assertEquals(versionstamps[i], versionstamp);

                long segmentId = analysis.getFirst().segmentId();
                assertEquals(segmentId, valueTuple.getLong(0));

                long position = valueTuple.getLong(1);
                assertEquals(i == 0 ? 0 : first.length, position);

                long length = valueTuple.getLong(2);
                assertEquals(i == 0 ? first.length : second.length, length);

                assertEquals(volumeTestPrefix.asLong(), valueTuple.getLong(3));
            }
        }
    }

    @Test
    void shouldRecordAppendAndDeleteOperationsInChangeLog() throws IOException {
        byte[] first = new byte[]{1, 2, 3};
        byte[] second = new byte[]{4, 5, 6};
        ByteBuffer[] entries = {ByteBuffer.wrap(first), ByteBuffer.wrap(second)};

        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstamps = appendResult.getVersionstampedKeys();
        assertEquals(2, versionstamps.length);

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, versionstamps);
            tr.commit().join();
        }
        deleteResult.complete();

        List<SegmentAnalysis> analysis = volume.analyze();

        try (Transaction tr = context.getTransactionManager().create()) {
            Range range = subspace.range(Tuple.from(Subspaces.CHANGELOG_SUBSPACE));
            List<KeyValue> changeLogEntries = tr.getRange(range).asList().join();

            assertEquals(4, changeLogEntries.size());

            long previousLogSeq = -1;
            for (int i = 0; i < changeLogEntries.size(); i++) {
                KeyValue kv = changeLogEntries.get(i);
                Tuple keyTuple = subspace.unpack(kv.getKey());
                Tuple valueTuple = Tuple.fromBytes(kv.getValue());

                long logSeq = keyTuple.getLong(1);
                assertTrue(logSeq > previousLogSeq);
                previousLogSeq = logSeq;

                long rawParentOpKind = keyTuple.getLong(2);
                ParentOperationKind parentOpKind = ParentOperationKind.valueOf((byte) rawParentOpKind);

                long rawOpKind = keyTuple.getLong(3);
                OperationKind operationKind = OperationKind.valueOf((byte) rawOpKind);
                Versionstamp versionstamp = keyTuple.getVersionstamp(4);

                if (i < 2) {
                    assertEquals(ParentOperationKind.LIFECYCLE, parentOpKind);
                    assertEquals(OperationKind.APPEND, operationKind);
                    assertEquals(versionstamps[i], versionstamp);

                    long segmentId = analysis.getFirst().segmentId();
                    assertEquals(segmentId, valueTuple.getLong(0));

                    long position = valueTuple.getLong(1);
                    assertEquals(i == 0 ? 0 : first.length, position);

                    long length = valueTuple.getLong(2);
                    assertEquals(i == 0 ? first.length : second.length, length);
                } else {
                    assertEquals(ParentOperationKind.FINALIZATION, parentOpKind);
                    assertEquals(OperationKind.DELETE, operationKind);
                    assertEquals(versionstamps[i - 2], versionstamp);

                    long segmentId = analysis.getFirst().segmentId();
                    assertEquals(segmentId, valueTuple.getLong(0));

                    long position = valueTuple.getLong(1);
                    assertEquals((i - 2) == 0 ? 0 : first.length, position);

                    long length = valueTuple.getLong(2);
                    assertEquals((i - 2) == 0 ? first.length : second.length, length);
                }

                assertEquals(volumeTestPrefix.asLong(), valueTuple.getLong(3));
            }
        }
    }

    @Test
    void shouldTriggerWatchers_onAppendOperation() throws IOException {
        ByteBuffer[] entries = getEntries(2);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, entries);
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            byte[] value = tr.get(volume.computeMutationTriggerKey()).join();
            assertNotNull(value);
        }
    }

    @Test
    void shouldTriggerWatchers_onDeleteOperation() throws IOException {
        ByteBuffer[] entries = getEntries(2);
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }

        byte[] valueAfterAppend;
        try (Transaction tr = context.getTransactionManager().create()) {
            valueAfterAppend = tr.get(volume.computeMutationTriggerKey()).join();
            assertNotNull(valueAfterAppend);
        }

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, appendResult.getVersionstampedKeys());
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            byte[] valueAfterDelete = tr.get(volume.computeMutationTriggerKey()).join();
            assertNotNull(valueAfterDelete);
            assertNotEquals(valueAfterAppend, valueAfterDelete);
        }
    }

    @Test
    void shouldTriggerWatchers_onUpdateOperation() throws IOException, KeyNotFoundException {
        ByteBuffer[] entries = {ByteBuffer.allocate(6).put("foobar".getBytes()).flip()};
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }

        byte[] valueAfterAppend;
        try (Transaction tr = context.getTransactionManager().create()) {
            valueAfterAppend = tr.get(volume.computeMutationTriggerKey()).join();
            assertNotNull(valueAfterAppend);
        }

        Versionstamp versionstamp = appendResult.getVersionstampedKeys()[0];
        VersionstampedEntry keyEntry = new VersionstampedEntry(versionstamp, ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip());
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, keyEntry);
            tr.commit().join();
        }
        updateResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            byte[] valueAfterUpdate = tr.get(volume.computeMutationTriggerKey()).join();
            assertNotNull(valueAfterUpdate);
            assertNotEquals(valueAfterAppend, valueAfterUpdate);
        }
    }

    @Test
    void shouldRecordAppendAndUpdateOperationsInChangeLog() throws IOException, KeyNotFoundException {
        byte[] original = new byte[]{1, 2, 3};
        ByteBuffer[] entries = {ByteBuffer.wrap(original)};

        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp versionstamp = appendResult.getVersionstampedKeys()[0];

        byte[] updated = new byte[]{4, 5, 6, 7};
        VersionstampedEntry keyEntry = new VersionstampedEntry(versionstamp, ByteBuffer.wrap(updated));
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, keyEntry);
            tr.commit().join();
        }
        updateResult.complete();

        List<SegmentAnalysis> analysis = volume.analyze();
        long segmentId = analysis.getFirst().segmentId();

        try (Transaction tr = context.getTransactionManager().create()) {
            Range range = subspace.range(Tuple.from(Subspaces.CHANGELOG_SUBSPACE));
            List<KeyValue> changeLogEntries = tr.getRange(range).asList().join();

            assertEquals(2, changeLogEntries.size());

            long previousLogSeq = -1;
            for (int i = 0; i < changeLogEntries.size(); i++) {
                KeyValue kv = changeLogEntries.get(i);
                Tuple keyTuple = subspace.unpack(kv.getKey());
                Tuple valueTuple = Tuple.fromBytes(kv.getValue());

                long logSeq = keyTuple.getLong(1);
                assertTrue(logSeq > previousLogSeq);
                previousLogSeq = logSeq;

                long rawParentOpKind = keyTuple.getLong(2);
                ParentOperationKind parentOpKind = ParentOperationKind.valueOf((byte) rawParentOpKind);
                assertEquals(ParentOperationKind.LIFECYCLE, parentOpKind);

                long rawOpKind = keyTuple.getLong(3);
                OperationKind operationKind = OperationKind.valueOf((byte) rawOpKind);
                Versionstamp changeLogVersionstamp = keyTuple.getVersionstamp(4);

                assertEquals(versionstamp, changeLogVersionstamp);

                if (i == 0) {
                    // First entry: APPEND for the original data
                    assertEquals(OperationKind.APPEND, operationKind);
                    assertEquals(segmentId, valueTuple.getLong(0));
                    assertEquals(0, valueTuple.getLong(1));
                    assertEquals(original.length, valueTuple.getLong(2));
                    assertEquals(volumeTestPrefix.asLong(), valueTuple.getLong(3));
                } else {
                    // Second entry: UPDATE containing both prev and current metadata
                    assertEquals(OperationKind.UPDATE, operationKind);
                    // Current metadata
                    assertEquals(segmentId, valueTuple.getLong(0));
                    assertEquals(original.length, valueTuple.getLong(1));
                    assertEquals(updated.length, valueTuple.getLong(2));
                    // Previous metadata
                    assertEquals(segmentId, valueTuple.getLong(3));
                    assertEquals(0, valueTuple.getLong(4));
                    assertEquals(original.length, valueTuple.getLong(5));
                    assertEquals(volumeTestPrefix.asLong(), valueTuple.getLong(6));
                }
            }
        }
    }

    @Test
    void shouldRecordAppendAndUpdateOperationsInChangeLogWhenUpdatingInSameTransaction() throws IOException, KeyNotFoundException {
        // Behavior: An entry is appended and then updated in the same transaction. The changelog holds an
        // append and an update record under the entry's key, and the update record carries the appended
        // metadata as the previous one.
        AppendResult appendResult;
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(1));
            Versionstamp incompleteKey = Versionstamp.incomplete(appendResult.getAppendedEntries()[0].userVersion());
            updateResult = volume.update(session, new VersionstampedEntry(incompleteKey, getEntry()));
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];
        EntryMetadata appendedMetadata = appendResult.getAppendedEntries()[0].metadata();
        EntryMetadata updatedMetadata = updateResult.entries()[0].metadata();

        try (Transaction tr = context.getTransactionManager().create()) {
            Range range = subspace.range(Tuple.from(Subspaces.CHANGELOG_SUBSPACE));
            List<KeyValue> changeLogEntries = tr.getRange(range).asList().join();

            assertEquals(2, changeLogEntries.size());

            Tuple appendKeyTuple = subspace.unpack(changeLogEntries.get(0).getKey());
            assertEquals(OperationKind.APPEND, OperationKind.valueOf((byte) appendKeyTuple.getLong(3)));
            assertEquals(key, appendKeyTuple.getVersionstamp(4));

            Tuple updateKeyTuple = subspace.unpack(changeLogEntries.get(1).getKey());
            assertEquals(OperationKind.UPDATE, OperationKind.valueOf((byte) updateKeyTuple.getLong(3)));
            assertEquals(key, updateKeyTuple.getVersionstamp(4));

            Tuple updateValueTuple = Tuple.fromBytes(changeLogEntries.get(1).getValue());
            // Current metadata
            assertEquals(updatedMetadata.segmentId(), updateValueTuple.getLong(0));
            assertEquals(updatedMetadata.position(), updateValueTuple.getLong(1));
            assertEquals(updatedMetadata.length(), updateValueTuple.getLong(2));
            // Previous metadata
            assertEquals(appendedMetadata.segmentId(), updateValueTuple.getLong(3));
            assertEquals(appendedMetadata.position(), updateValueTuple.getLong(4));
            assertEquals(appendedMetadata.length(), updateValueTuple.getLong(5));
        }
    }

    @Test
    void shouldRecordAppendAndDeleteOperationsInChangeLogWhenDeletingInSameTransaction() throws IOException {
        // Behavior: An entry is appended and then deleted in the same transaction. The changelog holds an
        // append and a delete record under the entry's key, and the delete record carries the appended
        // metadata.
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, getEntries(1));
            volume.delete(session, Versionstamp.incomplete(appendResult.getAppendedEntries()[0].userVersion()));
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];
        EntryMetadata appendedMetadata = appendResult.getAppendedEntries()[0].metadata();

        try (Transaction tr = context.getTransactionManager().create()) {
            Range range = subspace.range(Tuple.from(Subspaces.CHANGELOG_SUBSPACE));
            List<KeyValue> changeLogEntries = tr.getRange(range).asList().join();

            assertEquals(2, changeLogEntries.size());

            Tuple appendKeyTuple = subspace.unpack(changeLogEntries.get(0).getKey());
            assertEquals(OperationKind.APPEND, OperationKind.valueOf((byte) appendKeyTuple.getLong(3)));
            assertEquals(key, appendKeyTuple.getVersionstamp(4));

            Tuple deleteKeyTuple = subspace.unpack(changeLogEntries.get(1).getKey());
            assertEquals(OperationKind.DELETE, OperationKind.valueOf((byte) deleteKeyTuple.getLong(3)));
            assertEquals(key, deleteKeyTuple.getVersionstamp(4));

            Tuple deleteValueTuple = Tuple.fromBytes(changeLogEntries.get(1).getValue());
            assertEquals(appendedMetadata.segmentId(), deleteValueTuple.getLong(0));
            assertEquals(appendedMetadata.position(), deleteValueTuple.getLong(1));
            assertEquals(appendedMetadata.length(), deleteValueTuple.getLong(2));
        }
    }

    @Test
    void shouldDeleteEntriesByRef() throws IOException {
        // Behavior: Appends two entries, retrieves their key and metadata via getRange, deletes them
        // using deleteByRef, and verifies entries are no longer readable.
        ByteBuffer[] entries = {
                ByteBuffer.allocate(6).put("foobar".getBytes()).flip(),
                ByteBuffer.allocate(6).put("barfoo".getBytes()).flip(),
        };
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        List<VolumeEntryRef> entryRefs = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                entryRefs.add(new VolumeEntryRef(volumeEntry.key(), EntryMetadata.decode(volumeEntry.metadata())));
            }
        }
        assertEquals(2, entryRefs.size());

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.deleteByRef(session, entryRefs.toArray(new VolumeEntryRef[0]));
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (Versionstamp versionstamp : versionstampedKeys) {
                assertNull(volume.get(session, versionstamp));
            }
        }
    }

    @Test
    void shouldDeleteByRefEntryAppendedInSameTransaction() throws IOException {
        // Behavior: Two entries are appended and the first one is deleted by ref in the same transaction.
        // After the commit the volume holds only the second entry.
        ByteBuffer[] entries = getEntries(2);
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendedEntry appendedEntry = volume.append(session, entries).getAppendedEntries()[0];
            Versionstamp key = Versionstamp.incomplete(appendedEntry.userVersion());
            volume.deleteByRef(session, new VolumeEntryRef(key, appendedEntry.metadata()));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterator<VolumeEntry> iterator = volume.getRange(session).iterator();
            assertEquals(entries[1].rewind(), iterator.next().versionstampedEntry().entry());
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenDeletingByRefWithoutRefs() {
        // Behavior: Calling deleteByRef with zero entry refs throws IllegalArgumentException.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.deleteByRef(session));
        }
    }

    @Test
    void shouldThrowNullPointerExceptionWhenDeletingByRefWithNullKey() throws IOException {
        // Behavior: A ref without a key is deleted by ref. It fails with NullPointerException.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, getEntries(1));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VolumeEntry volumeEntry = volume.getRange(session).iterator().next();
            VolumeEntryRef entryRef = new VolumeEntryRef(null, EntryMetadata.decode(volumeEntry.metadata()));
            assertThrows(NullPointerException.class, () -> volume.deleteByRef(session, entryRef));
        }
    }

    @Test
    void shouldInsertEntriesWithKnownVersionstamps() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: Inserts two entries with caller-provided complete versionstamps,
        // reads them back, and verifies the data matches.
        Versionstamp key1 = TestUtil.generateVersionstamp(0);
        Versionstamp key2 = TestUtil.generateVersionstamp(1);

        byte[] data1 = "hello".getBytes();
        byte[] data2 = "world".getBytes();

        VersionstampedEntry[] pairs = {
                new VersionstampedEntry(key1, ByteBuffer.wrap(data1)),
                new VersionstampedEntry(key2, ByteBuffer.wrap(data2)),
        };

        InsertResult insertResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            insertResult = volume.insert(session, pairs);
            tr.commit().join();
        }
        insertResult.complete();

        assertEquals(2, insertResult.entries().length);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            ByteBuffer result1 = volume.get(session, key1);
            assertNotNull(result1);
            assertEquals(ByteBuffer.wrap(data1), result1);

            ByteBuffer result2 = volume.get(session, key2);
            assertNotNull(result2);
            assertEquals(ByteBuffer.wrap(data2), result2);
        }
    }

    @Test
    void shouldInsertEntryWithKeyOfEntryDeletedInSameTransaction() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: An entry is appended and then deleted in the same transaction. A later transaction inserts
        // a new entry under its key. Reading the key returns the inserted entry.
        Versionstamp key = appendAndDeleteFirstEntryInSameTransaction(getEntries(1))[0];

        ByteBuffer insertedEntry = getEntry();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.insert(session, new VersionstampedEntry(key, insertedEntry));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertEquals(insertedEntry.rewind(), volume.get(session, key));
        }
    }

    @Test
    void shouldThrowExceptionWhenInsertingDuplicateVersionstamp() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: Inserting an entry with a versionstamp that already exists throws VersionstampAlreadyExistsException.
        Versionstamp key = TestUtil.generateVersionstamp(0);
        byte[] data = "hello".getBytes();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.insert(session, new VersionstampedEntry(key, ByteBuffer.wrap(data)));
            tr.commit().join();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VersionstampAlreadyExistsException.class,
                    () -> volume.insert(session, new VersionstampedEntry(key, ByteBuffer.wrap("other".getBytes()))));
        }
    }

    @Test
    void shouldThrowVersionstampAlreadyExistsExceptionWhenInsertingSameKeyTwice() {
        // Behavior: One call inserts the same key twice. It fails with VersionstampAlreadyExistsException.
        Versionstamp key = TestUtil.generateVersionstamp(0);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry first = new VersionstampedEntry(key, getEntry());
            VersionstampedEntry second = new VersionstampedEntry(key, getEntry());
            assertThrows(VersionstampAlreadyExistsException.class, () -> volume.insert(session, first, second));
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenInsertingEmptyPairs() {
        // Behavior: Calling insert with zero pairs throws IllegalArgumentException.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.insert(session));
        }
    }

    @Test
    void shouldThrowEntrySizeExceedsLimitExceptionOnInsert() {
        // Behavior: Inserting an entry larger than ENTRY_SIZE_LIMIT throws EntrySizeExceedsLimitException.
        Versionstamp key = TestUtil.generateVersionstamp(0);
        ByteBuffer oversizedEntry = randomBytes(Volume.ENTRY_SIZE_LIMIT + 1);
        VersionstampedEntry pair = new VersionstampedEntry(key, oversizedEntry);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(EntrySizeExceedsLimitException.class, () -> volume.insert(session, pair));
        }
    }

    @Test
    void shouldThrowVolumeReadOnlyExceptionOnInsert() {
        // Behavior: Inserting into a read-only volume throws VolumeReadOnlyException.
        volume.setStatus(VolumeStatus.READONLY);

        Versionstamp key = TestUtil.generateVersionstamp(0);
        VersionstampedEntry pair = new VersionstampedEntry(key, ByteBuffer.wrap("data".getBytes()));

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(VolumeReadOnlyException.class, () -> volume.insert(session, pair));
        }
    }

    @Test
    void shouldInsertAndDeleteEntries() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: Inserts entries with known versionstamps, deletes them, and verifies they return null on read.
        Versionstamp key1 = TestUtil.generateVersionstamp(0);
        Versionstamp key2 = TestUtil.generateVersionstamp(1);

        VersionstampedEntry[] pairs = {
                new VersionstampedEntry(key1, ByteBuffer.wrap("hello".getBytes())),
                new VersionstampedEntry(key2, ByteBuffer.wrap("world".getBytes())),
        };

        InsertResult insertResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            insertResult = volume.insert(session, pairs);
            tr.commit().join();
        }
        insertResult.complete();

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.delete(session, key1, key2);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertNull(volume.get(session, key1));
            assertNull(volume.get(session, key2));
        }
    }

    @Test
    void shouldInsertAndUpdateEntries() throws IOException, VersionstampAlreadyExistsException, KeyNotFoundException {
        // Behavior: Inserts entries with known versionstamps, updates them with new data,
        // and verifies the updated data is readable.
        Versionstamp key = TestUtil.generateVersionstamp(0);
        byte[] originalData = "original".getBytes();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            InsertResult insertResult = volume.insert(session, new VersionstampedEntry(key, ByteBuffer.wrap(originalData)));
            tr.commit().join();
            insertResult.complete();
        }

        byte[] updatedData = "updated".getBytes();
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, new VersionstampedEntry(key, ByteBuffer.wrap(updatedData)));
            tr.commit().join();
        }
        updateResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            ByteBuffer result = volume.get(session, key);
            assertNotNull(result);
            assertEquals(ByteBuffer.wrap(updatedData), result);
        }
    }

    @Test
    void shouldUpdateSegmentCardinalityAndUsedBytesOnInsert() throws IOException, VersionstampAlreadyExistsException {
        // Behavior: Inserting entries with known versionstamps correctly updates segment
        // cardinality and used bytes, with a zero garbage percentage.
        byte[] data = "hello".getBytes(); // 5 bytes each
        int entryCount = 3;

        VersionstampedEntry[] entries = new VersionstampedEntry[entryCount];
        for (int i = 0; i < entryCount; i++) {
            entries[i] = new VersionstampedEntry(TestUtil.generateVersionstamp(i), ByteBuffer.wrap(data));
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            InsertResult insertResult = volume.insert(session, entries);
            tr.commit().join();
            insertResult.complete();
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            assertEquals(1, analysis.size());

            SegmentAnalysis segmentAnalysis = analysis.getFirst();
            assertEquals(entryCount, segmentAnalysis.cardinality());
            assertEquals((long) entryCount * data.length, segmentAnalysis.usedBytes());
            assertEquals(0.0, segmentAnalysis.garbagePercentage());
            assertEquals(segmentAnalysis.size() - segmentAnalysis.usedBytes(), segmentAnalysis.freeBytes());
        }
    }

    @Test
    void shouldUpdateSegmentCardinalityWhenDeletingByRef() throws IOException {
        // Behavior: Deleting entries correctly decreases segment cardinality and used bytes.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            volume.append(session, getEntries(10));
            tr.commit().join();
        }

        List<VolumeEntryRef> entryRefs = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                entryRefs.add(new VolumeEntryRef(volumeEntry.key(), EntryMetadata.decode(volumeEntry.metadata())));
            }
        }

        // Delete entries at indices 3-6 (4 entries)
        VolumeEntryRef[] toDelete = entryRefs.subList(3, 7).toArray(new VolumeEntryRef[0]);
        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.deleteByRef(session, toDelete);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            SegmentAnalysis segmentAnalysis = analysis.getFirst();
            assertTrue(segmentAnalysis.garbagePercentage() > 0);
            long garbageBytes = segmentAnalysis.size() - segmentAnalysis.freeBytes() - segmentAnalysis.usedBytes();
            assertEquals(40, garbageBytes); // Deleted 4 items, test entry size is 10.
        }
    }

    @Test
    void shouldUpdateEntriesByRef() throws IOException {
        // Behavior: Appends two entries, retrieves their versionstamps and metadata, updates them with new data
        // using updateByRef, and verifies the new data is readable via volume.get.
        Versionstamp[] versionstampedKeys;

        {
            ByteBuffer[] entries = {
                    ByteBuffer.allocate(6).put("foobar".getBytes()).flip(),
                    ByteBuffer.allocate(6).put("barfoo".getBytes()).flip(),
            };
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.append(session, entries);
                tr.commit().join();
            }
            versionstampedKeys = result.getVersionstampedKeys();
        }

        {
            List<EntryMetadata> metadataList = new ArrayList<>();
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                for (VolumeEntry volumeEntry : volume.getRange(session)) {
                    metadataList.add(EntryMetadata.decode(volumeEntry.metadata()));
                }
            }
            assertEquals(2, metadataList.size());

            VolumeEntryUpdate[] entryUpdates = new VolumeEntryUpdate[2];
            entryUpdates[0] = new VolumeEntryUpdate(versionstampedKeys[0], metadataList.get(0), ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip());
            entryUpdates[1] = new VolumeEntryUpdate(versionstampedKeys[1], metadataList.get(1), ByteBuffer.allocate(6).put("BARFOO".getBytes()).flip());

            UpdateResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                result = volume.updateByRef(session, entryUpdates);
                tr.commit().join();
            }
            result.complete();

            List<ByteBuffer> retrievedEntries = new ArrayList<>();
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                for (Versionstamp versionstamp : versionstampedKeys) {
                    ByteBuffer buffer = volume.get(session, versionstamp);
                    retrievedEntries.add(buffer);
                }
            }
            assertEquals(ByteBuffer.wrap("FOOBAR".getBytes()), retrievedEntries.get(0));
            assertEquals(ByteBuffer.wrap("BARFOO".getBytes()), retrievedEntries.get(1));
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenUpdatingByRefWithoutUpdates() {
        // Behavior: Calling updateByRef with zero entry updates throws IllegalArgumentException.
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(IllegalArgumentException.class, () -> volume.updateByRef(session));
        }
    }

    @Test
    void shouldThrowEntrySizeExceedsLimitExceptionWhenUpdatingByRefWithOversizedEntry() throws IOException {
        // Behavior: Updating with an entry larger than ENTRY_SIZE_LIMIT throws EntrySizeExceedsLimitException.
        ByteBuffer smallEntry = ByteBuffer.allocate(10).put("small".getBytes()).flip();
        Versionstamp versionstampedKey;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, smallEntry);
            tr.commit().join();
            versionstampedKey = result.getVersionstampedKeys()[0];
        }

        EntryMetadata metadata;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Iterable<VolumeEntry> iterable = volume.getRange(session);
            VolumeEntry volumeEntry = iterable.iterator().next();
            metadata = EntryMetadata.decode(volumeEntry.metadata());
        }

        ByteBuffer oversizedEntry = randomBytes(Volume.ENTRY_SIZE_LIMIT + 1);
        VolumeEntryUpdate entryUpdate = new VolumeEntryUpdate(versionstampedKey, metadata, oversizedEntry);

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(EntrySizeExceedsLimitException.class, () -> volume.updateByRef(session, entryUpdate));
        }
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenUpdatingByRefWithSameKeyTwice() throws IOException {
        // Behavior: One call carries two updates for the same key. It fails with IllegalArgumentException.
        Versionstamp key;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            tr.commit().join();
            key = result.getVersionstampedKeys()[0];
        }

        EntryMetadata metadata;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VolumeEntry volumeEntry = volume.getRange(session).iterator().next();
            metadata = EntryMetadata.decode(volumeEntry.metadata());
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VolumeEntryUpdate first = new VolumeEntryUpdate(key, metadata, getEntry());
            VolumeEntryUpdate second = new VolumeEntryUpdate(key, metadata, getEntry());
            assertThrows(IllegalArgumentException.class, () -> volume.updateByRef(session, first, second));
        }
    }

    @Test
    void shouldUpdateSegmentCardinalityWhenUpdatingByRef() throws IOException {
        // Behavior: When entries move to new segments during the update, cardinality is correctly adjusted.
        // Old segments get cardinality 0, new segments get the entries.
        long bufferSize = 100480;
        long segmentSize = VolumeConfiguration.segmentSize;
        long numIterations = 2 * (segmentSize / bufferSize);

        ByteBuffer[] entries = new ByteBuffer[(int) numIterations];
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            for (int i = 0; i < numIterations; i++) {
                entries[i] = randomBytes((int) bufferSize);
            }
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }

        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        List<EntryMetadata> metadataList = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                metadataList.add(EntryMetadata.decode(volumeEntry.metadata()));
            }
        }

        VolumeEntryUpdate[] entryUpdates = new VolumeEntryUpdate[metadataList.size()];
        for (int i = 0; i < metadataList.size(); i++) {
            entryUpdates[i] = new VolumeEntryUpdate(versionstampedKeys[i], metadataList.get(i), randomBytes((int) bufferSize));
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            UpdateResult updateResult = volume.updateByRef(session, entryUpdates);
            tr.commit().join();
            updateResult.complete();
        }

        List<SegmentAnalysis> segmentAnalysis = volume.analyze();
        assertEquals(4, segmentAnalysis.size());

        long staleCount = segmentAnalysis.stream().filter(a -> a.cardinality() == 0).count();
        long liveCount = segmentAnalysis.stream().filter(a -> a.cardinality() > 0).count();
        assertEquals(2, staleCount);
        assertEquals(2, liveCount);

        for (SegmentAnalysis analysis : segmentAnalysis) {
            if (analysis.cardinality() > 0) {
                assertEquals(10, analysis.cardinality());
            }
        }
    }

    @Test
    void shouldPreserveVersionstampKeysWhenUpdatingByRef() throws IOException {
        // Behavior: After the update, the same versionstamp keys still point to the updated entries
        // (the keys don't change, only the data and metadata do).
        ByteBuffer[] originalEntries = {
                ByteBuffer.allocate(6).put("foobar".getBytes()).flip(),
                ByteBuffer.allocate(6).put("barfoo".getBytes()).flip(),
        };
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, originalEntries);
            tr.commit().join();
        }
        Versionstamp[] originalKeys = appendResult.getVersionstampedKeys();

        List<EntryMetadata> metadataList = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                metadataList.add(EntryMetadata.decode(volumeEntry.metadata()));
            }
        }

        VolumeEntryUpdate[] entryUpdates = new VolumeEntryUpdate[2];
        entryUpdates[0] = new VolumeEntryUpdate(originalKeys[0], metadataList.get(0), ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip());
        entryUpdates[1] = new VolumeEntryUpdate(originalKeys[1], metadataList.get(1), ByteBuffer.allocate(6).put("BARFOO".getBytes()).flip());

        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.updateByRef(session, entryUpdates);
            tr.commit().join();
        }
        updateResult.complete();

        UpdatedEntry[] updatedEntries = updateResult.entries();
        assertEquals(2, updatedEntries.length);
        assertEquals(originalKeys[0], updatedEntries[0].versionstamp());
        assertEquals(originalKeys[1], updatedEntries[1].versionstamp());

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            ByteBuffer first = volume.get(session, originalKeys[0]);
            assertEquals(ByteBuffer.wrap("FOOBAR".getBytes()), first);
            ByteBuffer second = volume.get(session, originalKeys[1]);
            assertEquals(ByteBuffer.wrap("BARFOO".getBytes()), second);
        }
    }

    @Test
    void shouldRecordUpdateOperationInChangeLog_updateByRef() throws IOException {
        // Behavior: Appends entries via Volume, updates some via Volume.updateByRef,
        // and verifies the ChangeLog contains UPDATE entries with correct before/after coordinates,
        // versionstamps, and prefix.
        ByteBuffer[] entries = getEntries(3);
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        List<EntryMetadata> metadataList = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                metadataList.add(EntryMetadata.decode(volumeEntry.metadata()));
            }
        }
        assertEquals(3, metadataList.size());

        EntryMetadata prevMeta0 = metadataList.get(0);
        EntryMetadata prevMeta1 = metadataList.get(1);
        VolumeEntryUpdate[] entryUpdates = {
                new VolumeEntryUpdate(versionstampedKeys[0], prevMeta0, ByteBuffer.allocate(10).put("updated-00".getBytes()).flip()),
                new VolumeEntryUpdate(versionstampedKeys[1], prevMeta1, ByteBuffer.allocate(10).put("updated-01".getBytes()).flip()),
        };
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.updateByRef(session, entryUpdates);
            tr.commit().join();
        }
        updateResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            ChangeLogIterable iterable = new ChangeLogIterable(tr, subspace);
            List<ChangeLogEntry> changeLogEntries = new ArrayList<>();
            for (ChangeLogEntry entry : iterable) {
                changeLogEntries.add(entry);
            }

            // 3 APPENDs + 2 UPDATEs = 5 entries
            assertEquals(5, changeLogEntries.size());

            for (int i = 0; i < 3; i++) {
                assertEquals(OperationKind.APPEND, changeLogEntries.get(i).getKind());
            }

            EntryMetadata[] prevMetadatas = {prevMeta0, prevMeta1};
            UpdatedEntry[] updatedEntries = updateResult.entries();

            for (int i = 3; i < 5; i++) {
                ChangeLogEntry updateEntry = changeLogEntries.get(i);
                assertEquals(OperationKind.UPDATE, updateEntry.getKind());

                assertTrue(updateEntry.hasBefore());
                assertTrue(updateEntry.hasAfter());

                int updatedIndex = i - 3;
                EntryMetadata prevMetadata = prevMetadatas[updatedIndex];
                EntryMetadata newMetadata = updatedEntries[updatedIndex].metadata();

                ChangeLogCoordinate before = updateEntry.getBefore().orElseThrow();
                assertEquals(prevMetadata.segmentId(), before.segmentId());
                assertEquals(prevMetadata.position(), before.position());
                assertEquals(prevMetadata.length(), before.length());

                ChangeLogCoordinate after = updateEntry.getAfter().orElseThrow();
                assertEquals(newMetadata.segmentId(), after.segmentId());
                assertEquals(newMetadata.position(), after.position());
                assertEquals(newMetadata.length(), after.length());

                assertEquals(versionstampedKeys[updatedIndex], updateEntry.getVersionstamp());

                assertEquals(volumeTestPrefix.asLong(), updateEntry.getPrefix());
            }
        }
    }

    @Test
    void shouldRecordDeleteOperationInChangeLog_deleteByRef() throws IOException {
        // Behavior: Appends entries via Volume, deletes some via Volume.deleteByRef,
        // and verifies the ChangeLog contains DELETE entries with correct metadata, versionstamps,
        // and coordinates.
        ByteBuffer[] entries = getEntries(3);
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp[] versionstampedKeys = appendResult.getVersionstampedKeys();

        List<VolumeEntryRef> entryRefs = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                entryRefs.add(new VolumeEntryRef(volumeEntry.key(), EntryMetadata.decode(volumeEntry.metadata())));
            }
        }
        assertEquals(3, entryRefs.size());

        VolumeEntryRef[] toDelete = entryRefs.subList(0, 2).toArray(new VolumeEntryRef[0]);
        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.deleteByRef(session, toDelete);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            ChangeLogIterable iterable = new ChangeLogIterable(tr, subspace);
            List<ChangeLogEntry> changeLogEntries = new ArrayList<>();
            for (ChangeLogEntry entry : iterable) {
                changeLogEntries.add(entry);
            }

            // 3 APPENDs + 2 DELETEs = 5 entries
            assertEquals(5, changeLogEntries.size());

            // First 3 are APPENDs
            for (int i = 0; i < 3; i++) {
                assertEquals(OperationKind.APPEND, changeLogEntries.get(i).getKind());
            }

            // Last 2 are DELETEs
            for (int i = 3; i < 5; i++) {
                ChangeLogEntry deleteEntry = changeLogEntries.get(i);
                assertEquals(OperationKind.DELETE, deleteEntry.getKind());

                // DELETE: before present, after absent
                assertTrue(deleteEntry.hasBefore());
                assertFalse(deleteEntry.hasAfter());

                int deletedIndex = i - 3;
                EntryMetadata deletedMetadata = toDelete[deletedIndex].metadata();
                ChangeLogCoordinate before = deleteEntry.getBefore().orElseThrow();
                assertEquals(deletedMetadata.segmentId(), before.segmentId());
                assertEquals(deletedMetadata.position(), before.position());
                assertEquals(deletedMetadata.length(), before.length());

                assertEquals(versionstampedKeys[deletedIndex], deleteEntry.getVersionstamp());

                assertEquals(volumeTestPrefix.asLong(), deleteEntry.getPrefix());
            }
        }
    }

    @Test
    void shouldFindCorrectSegmentPositionWithMultiplePrefixes() throws IOException {
        // Behavior: When multiple prefixes write to the same segment in an interleaved order, closing
        // and reopening the Volume must recover the correct (highest) write position, and subsequent
        // appends must not corrupt previously written data.

        Prefix prefixA = new Prefix("prefix-a");
        Prefix prefixB = new Prefix("prefix-b");

        ByteBuffer entryA1 = getEntry();
        ByteBuffer entryB1 = getEntry();
        ByteBuffer entryA2 = getEntry();

        List<Versionstamp> allKeys = new ArrayList<>();

        // Tx1: Append entry to prefix A (lands at position 0)
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixA);
                result = volume.append(session, entryA1);
                tr.commit().join();
            }
            allKeys.add(result.getVersionstampedKeys()[0]);
        }

        // Tx2: Append entry to prefix B (lands after A's entry)
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixB);
                result = volume.append(session, entryB1);
                tr.commit().join();
            }
            allKeys.add(result.getVersionstampedKeys()[0]);
        }

        // Tx3: Append entry to prefix A again (lands at the highest position)
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixA);
                result = volume.append(session, entryA2);
                tr.commit().join();
            }
            allKeys.add(result.getVersionstampedKeys()[0]);
        }

        List<SegmentAnalysis> analysis = volume.analyze();
        assertEquals(1, analysis.size());
        long segmentId = analysis.getFirst().segmentId();

        volume.close();

        // Verify the tail pointer reflects the last (third) entry written
        try (Transaction tr = context.getTransactionManager().create()) {
            SegmentTailPointer tailPointer = SegmentSubspaceUtil.locateTailPointer(tr, volume.getConfig().subspace(), segmentId);
            assertEquals(allKeys.get(2), tailPointer.versionstamp());
            assertEquals(entryA1.capacity() + entryB1.capacity(), tailPointer.position());
            assertEquals(entryA2.capacity(), tailPointer.length());

            long expectedNextPosition = entryA1.capacity() + entryB1.capacity() + entryA2.capacity();
            assertEquals(expectedNextPosition, tailPointer.nextPosition());
        }

        Volume reopenedVolume = service.openVolume(volume.getConfig());

        ByteBuffer entryA3 = getEntry();
        {
            AppendResult result;
            try (Transaction tr = context.getTransactionManager().create()) {
                VolumeSession session = new VolumeSession(tr, prefixA);
                result = reopenedVolume.append(session, entryA3);
                tr.commit().join();
            }
            allKeys.add(result.getVersionstampedKeys()[0]);
        }

        ByteBuffer[] expectedEntries = {entryA1, entryB1, entryA2, entryA3};
        Prefix[] prefixes = {prefixA, prefixB, prefixA, prefixA};

        try (Transaction tr = context.getTransactionManager().create()) {
            for (int i = 0; i < allKeys.size(); i++) {
                VolumeSession session = new VolumeSession(tr, prefixes[i]);
                ByteBuffer retrieved = reopenedVolume.get(session, allKeys.get(i));
                assertNotNull(retrieved, "Entry " + i + " should be readable");
                assertEquals(expectedEntries[i].rewind(), retrieved,
                        "Entry " + i + " data should match");
            }
        }
    }

    @Test
    void shouldPreserveOtherPrefixDataWhenClearingPrefix() throws IOException {
        // Behavior: Prefix A and prefix B each have three entries in the same segment. After
        // clearPrefix runs for prefix A, prefix B keeps its entries, entry metadata, cardinality,
        // and used bytes. Prefix A has no entries, no entry metadata, and no cardinality key.
        Prefix prefixA = new Prefix("prefix-a");
        Prefix prefixB = new Prefix("prefix-b");

        ByteBuffer[] entriesA = getEntries(3);
        ByteBuffer[] entriesB = getEntries(3);

        AppendResult resultB;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession sessionA = new VolumeSession(tr, prefixA);
            volume.append(sessionA, entriesA);

            VolumeSession sessionB = new VolumeSession(tr, prefixB);
            resultB = volume.append(sessionB, entriesB);
            tr.commit().join();
        }

        List<SegmentAnalysis> analysis = volume.analyze();
        assertEquals(1, analysis.size());
        long segmentId = analysis.getFirst().segmentId();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession sessionA = new VolumeSession(tr, prefixA);
            volume.clearPrefix(sessionA);
            tr.commit().join();
        }

        List<EntryMetadata> survivedMetadata = loadEntryMetadata();
        assertEquals(3, survivedMetadata.size(),
                "Only prefix B's entry metadata should be preserved");
        for (EntryMetadata metadata : survivedMetadata) {
            assertArrayEquals(prefixB.asBytes(), metadata.prefix());
        }

        byte[] entryPrefixB = volume.getConfig().subspace().pack(
                Tuple.from(ENTRY_SUBSPACE, prefixB.asBytes()));
        try (Transaction tr = context.getTransactionManager().create()) {
            List<KeyValue> entryEntries = tr.getRange(Range.startsWith(entryPrefixB)).asList().join();
            assertEquals(3, entryEntries.size(),
                    "Prefix B's ENTRY_SUBSPACE entries should be preserved");
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession sessionB = new VolumeSession(tr, prefixB);
            for (Versionstamp key : resultB.getVersionstampedKeys()) {
                ByteBuffer retrieved = volume.get(sessionB, key);
                assertNotNull(retrieved, "Prefix B entry should still be readable");
            }
        }

        VolumeSubspace volumeSubspace = new VolumeSubspace(volume.getConfig().subspace());
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession sessionB = new VolumeSession(tr, prefixB);
            SegmentMetadata metadata = new SegmentMetadata(volumeSubspace, segmentId);
            assertEquals(3, metadata.cardinality(sessionB),
                    "Prefix B's cardinality should be preserved");
            assertTrue(metadata.usedBytes(sessionB) > 0,
                    "Prefix B's usedBytes should be preserved");
        }

        byte[] entryPrefixA = volume.getConfig().subspace().pack(
                Tuple.from(ENTRY_SUBSPACE, prefixA.asBytes()));
        try (Transaction tr = context.getTransactionManager().create()) {
            List<KeyValue> entryEntries = tr.getRange(Range.startsWith(entryPrefixA)).asList().join();
            assertTrue(entryEntries.isEmpty(),
                    "Prefix A's ENTRY_SUBSPACE entries should be cleared");
        }

        byte[] cardinalityKeyA = volume.getConfig().subspace().pack(
                Tuple.from(SEGMENT_STATS_SUBSPACE, segmentId, prefixA.asBytes(), CARDINALITY));
        try (Transaction tr = context.getTransactionManager().create()) {
            byte[] value = tr.get(cardinalityKeyA).join();
            assertNull(value, "Prefix A's cardinality should be cleared");
        }
    }

    @Test
    void shouldWriteNewReverseIndexAfterUpdate() throws IOException, KeyNotFoundException {
        // Behavior: After updating an entry via volume.update, the ENTRY_METADATA_SUBSPACE reverse
        // index contains the new metadata key pointing back to the versionstamp.
        ByteBuffer[] entries = {ByteBuffer.allocate(6).put("foobar".getBytes()).flip()};
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];

        VersionstampedEntry[] updateEntries = {new VersionstampedEntry(key, ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip())};
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, updateEntries);
            tr.commit().join();
        }
        updateResult.complete();

        byte[] newEncodedMetadata;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSubspace volumeSubspace = new VolumeSubspace(volume.getConfig().subspace());
            byte[] packedKey = volumeSubspace.packEntryKey(volumeTestPrefix, key);
            newEncodedMetadata = tr.get(packedKey).join();
            assertNotNull(newEncodedMetadata, "Updated entry metadata should exist in ENTRY_SUBSPACE");
        }

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSubspace volumeSubspace = new VolumeSubspace(volume.getConfig().subspace());
            byte[] reverseKey = volumeSubspace.packEntryMetadataKey(newEncodedMetadata);
            byte[] reverseValue = tr.get(reverseKey).join();
            assertNotNull(reverseValue, "ENTRY_METADATA_SUBSPACE should contain the new reverse index entry");

            Versionstamp decoded = VersionstampUtil.decodeVersionstampedValue(reverseValue);
            assertEquals(key, decoded, "Reverse index should point back to the original versionstamp");
        }
    }

    @Test
    void shouldTrackUsedBytesCorrectlyAfterSameSegmentUpdate() throws IOException, KeyNotFoundException {
        // Behavior: After updating an entry with different-sized data in the same segment,
        // usedBytes correctly reflects the new size (old bytes subtracted, new bytes added).
        byte[] smallData = "hi".getBytes(); // 2 bytes
        ByteBuffer[] entries = {ByteBuffer.allocate(smallData.length).put(smallData).flip()};

        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];

        long usedBytesBeforeUpdate;
        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            assertEquals(1, analysis.size());
            usedBytesBeforeUpdate = analysis.getFirst().usedBytes();
            assertEquals(smallData.length, usedBytesBeforeUpdate);
        }

        byte[] largerData = "hello world!".getBytes(); // 12 bytes
        VersionstampedEntry[] updateEntries = {new VersionstampedEntry(key, ByteBuffer.allocate(largerData.length).put(largerData).flip())};
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, updateEntries);
            tr.commit().join();
        }
        updateResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            List<SegmentAnalysis> analysis = volume.analyze(tr);
            assertEquals(1, analysis.size());
            SegmentAnalysis segmentAnalysis = analysis.getFirst();
            assertEquals(largerData.length, segmentAnalysis.usedBytes(),
                    "usedBytes should reflect the new entry size after same-segment update");
        }
    }

    @Test
    void shouldAllowDeleteByRefAfterUpdate() throws IOException, KeyNotFoundException {
        // Behavior: After updating an entry, deleteByRef with the new metadata
        // successfully deletes the entry.
        ByteBuffer[] entries = {ByteBuffer.allocate(6).put("foobar".getBytes()).flip()};
        AppendResult appendResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            tr.commit().join();
        }
        Versionstamp key = appendResult.getVersionstampedKeys()[0];

        VersionstampedEntry[] updateEntries = {new VersionstampedEntry(key, ByteBuffer.allocate(6).put("FOOBAR".getBytes()).flip())};
        UpdateResult updateResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            updateResult = volume.update(session, updateEntries);
            tr.commit().join();
        }
        updateResult.complete();

        VolumeEntryRef updatedEntryRef;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            List<VolumeEntryRef> entryRefs = new ArrayList<>();
            for (VolumeEntry volumeEntry : volume.getRange(session)) {
                entryRefs.add(new VolumeEntryRef(volumeEntry.key(), EntryMetadata.decode(volumeEntry.metadata())));
            }
            assertEquals(1, entryRefs.size());
            updatedEntryRef = entryRefs.getFirst();
        }

        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            deleteResult = volume.deleteByRef(session, updatedEntryRef);
            tr.commit().join();
        }
        deleteResult.complete();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertNull(volume.get(session, key), "Entry should be deleted");
        }
    }

    @Test
    void shouldThrowClosedVolumeExceptionOnAppendAfterClose() {
        // Behavior: append on a closed volume must throw ClosedVolumeException immediately
        volume.close();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            assertThrows(ClosedVolumeException.class, () -> volume.append(session, getEntries(1)));
        }
    }

    @Test
    void shouldThrowClosedVolumeExceptionOnUpdateAfterClose() throws IOException {
        // Behavior: update on a closed volume must throw ClosedVolumeException immediately
        Versionstamp key;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            AppendResult result = volume.append(session, getEntries(1));
            tr.commit().join();
            key = result.getVersionstampedKeys()[0];
        }

        volume.close();

        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            VersionstampedEntry pair = new VersionstampedEntry(key, getEntry());
            assertThrows(ClosedVolumeException.class, () -> volume.update(session, pair));
        }
    }

    @Test
    void shouldThrowClosedVolumeExceptionOnInsertAfterClose() {
        // Behavior: insert on a closed volume must throw ClosedVolumeException immediately
        volume.close();
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            Versionstamp key = TestUtil.generateVersionstamp(0);
            VersionstampedEntry pair = new VersionstampedEntry(key, getEntry());
            assertThrows(ClosedVolumeException.class, () -> volume.insert(session, pair));
        }
    }

    @Test
    void shouldNotBusySpinWhenClosedDuringAppend() throws InterruptedException {
        // Behavior: a concurrent close must terminate an in-flight append promptly, not busy-spin
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread.ofVirtual().start(() -> {
            started.countDown();
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    try (Transaction tr = context.getTransactionManager().create()) {
                        VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
                        volume.append(session, getEntries(1));
                        tr.commit().join();
                    }
                }
            } catch (ClosedVolumeException e) {
                // Expected
            } catch (Throwable t) {
                failure.set(t);
            } finally {
                done.countDown();
            }
        });

        started.await();
        Thread.sleep(50);
        volume.close();
        assertTrue(done.await(5, TimeUnit.SECONDS), "Writer did not terminate after volume close");
        assertNull(failure.get(), "Writer failed with unexpected exception");
    }
}