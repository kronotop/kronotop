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

import com.apple.foundationdb.KeySelector;
import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.ReadTransaction;
import com.apple.foundationdb.async.AsyncIterator;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Versionstamp;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.NoSuchElementException;


/**
 * Provides iteration over volume entries within a specified range.
 * <p>
 * This class wraps FoundationDB's async range query to iterate over entries stored in a Volume.
 * Each iteration returns a {@link VolumeEntry} containing the versionstamped key, entry data,
 * and encoded metadata. A key that holds a tombstone is skipped and does not count toward the limit.
 * <p>
 * Supports range filtering via {@link VersionstampedKeySelector}, limiting results, and reverse iteration.
 */
class VolumeIterable implements Iterable<VolumeEntry> {
    private final Volume volume;
    private final VolumeSession session;
    private final KeySelector begin;
    private final KeySelector end;
    private final int limit;
    private final boolean reverse;

    /**
     * Creates a new VolumeIterable for iterating over volume entries.
     *
     * @param volume  the volume to iterate over
     * @param session the session containing the transaction and prefix
     * @param begin   the starting key selector, or null to start from the beginning
     * @param end     the ending key selector, or null to iterate to the end
     * @param limit   maximum number of entries to return
     * @param reverse if true, iterates in reverse (descending) order
     */
    VolumeIterable(Volume volume, VolumeSession session, VersionstampedKeySelector begin, VersionstampedKeySelector end, int limit, boolean reverse) {
        this.volume = volume;
        this.session = session;
        this.limit = limit;
        this.reverse = reverse;

        VolumeSubspace subspace = volume.getSubspace();
        if (begin == null) {
            this.begin = KeySelector.firstGreaterOrEqual(subspace.packEntryKeyPrefix(session.prefix()));
        } else {
            this.begin = new KeySelector(
                    subspace.packEntryKey(session.prefix(), begin.getKey()), begin.orEqual(), begin.getOffset()
            );
        }
        if (end == null) {
            this.end = KeySelector.firstGreaterOrEqual(
                    ByteArrayUtil.strinc(subspace.packEntryKeyPrefix(session.prefix()))
            );
        } else {
            this.end = new KeySelector(
                    subspace.packEntryKey(session.prefix(), end.getKey()), end.orEqual(), end.getOffset()
            );
        }
    }

    @Nonnull
    @Override
    public Iterator<VolumeEntry> iterator() {
        return new VolumeIterator();
    }

    /**
     * Reads entry keys from FoundationDB in rounds and materializes the entries from the segments of
     * the volume. If tombstones use up part of a round's limit, the next round asks for that many
     * keys.
     */
    private class VolumeIterator implements Iterator<VolumeEntry> {
        private KeySelector roundBegin = begin;
        private KeySelector roundEnd = end;
        private int roundLimit = limit;
        private int roundKeys;
        private int roundTombstones;
        private byte[] lastKey;
        private AsyncIterator<KeyValue> asyncIterator = openRound();
        private KeyValue nextKeyValue;
        private EntryMetadata nextMetadata;

        private AsyncIterator<KeyValue> openRound() {
            return session.transaction().getRange(roundBegin, roundEnd, roundLimit, reverse).iterator();
        }

        @Override
        public boolean hasNext() {
            if (nextKeyValue != null) {
                return true;
            }
            while (true) {
                while (asyncIterator.hasNext()) {
                    KeyValue keyValue = asyncIterator.next();
                    roundKeys++;
                    lastKey = keyValue.getKey();
                    EntryMetadata metadata = EntryMetadata.decodeOrNull(keyValue.getValue());
                    if (metadata != null) {
                        nextKeyValue = keyValue;
                        nextMetadata = metadata;
                        return true;
                    }
                    roundTombstones++;
                }
                if (roundLimit == ReadTransaction.ROW_LIMIT_UNLIMITED || roundKeys < roundLimit || roundTombstones == 0) {
                    // The range is exhausted or the limit is filled.
                    return false;
                }
                if (reverse) {
                    roundEnd = KeySelector.firstGreaterOrEqual(lastKey);
                } else {
                    roundBegin = KeySelector.firstGreaterThan(lastKey);
                }
                roundLimit = roundTombstones;
                roundKeys = 0;
                roundTombstones = 0;
                asyncIterator = openRound();
            }
        }

        @Override
        public VolumeEntry next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            KeyValue keyValue = nextKeyValue;
            EntryMetadata metadata = nextMetadata;
            nextKeyValue = null;
            nextMetadata = null;

            Versionstamp key = (Versionstamp) volume.getConfig().subspace().unpack(keyValue.getKey()).get(2);
            try {
                ByteBuffer entry = volume.getByEntryMetadata(session.prefix(), key, metadata);
                return new VolumeEntry(new VersionstampedEntry(key, entry), keyValue.getValue());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
