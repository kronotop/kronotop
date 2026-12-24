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
import com.apple.foundationdb.async.AsyncIterable;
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
 * and encoded metadata.
 * <p>
 * Supports range filtering via {@link VersionstampedKeySelector}, limiting results, and reverse iteration.
 */
class VolumeIterable implements Iterable<VolumeEntry> {
    private final AsyncIterable<KeyValue> asyncIterable;
    private final Volume volume;
    private final VolumeSession session;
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
        this.asyncIterable = createAsyncIterable(session, begin, end);
    }

    private AsyncIterable<KeyValue> createAsyncIterable(
            VolumeSession session,
            VersionstampedKeySelector begin,
            VersionstampedKeySelector end
    ) {
        VolumeSubspace subspace = volume.getSubspace();
        KeySelector beginKeySelector;
        if (begin == null) {
            beginKeySelector = KeySelector.firstGreaterOrEqual(subspace.packEntryKeyPrefix(session.prefix()));
        } else {
            beginKeySelector = new KeySelector(
                    subspace.packEntryKey(session.prefix(), begin.getKey()), begin.orEqual(), begin.getOffset()
            );
        }

        KeySelector endKeySelector;
        if (end == null) {
            endKeySelector = KeySelector.firstGreaterOrEqual(
                    ByteArrayUtil.strinc(subspace.packEntryKeyPrefix(session.prefix()))
            );
        } else {
            endKeySelector = new KeySelector(
                    subspace.packEntryKey(session.prefix(), end.getKey()), end.orEqual(), end.getOffset()
            );
        }
        return session.transaction().getRange(beginKeySelector, endKeySelector, limit, reverse);
    }

    @Nonnull
    @Override
    public Iterator<VolumeEntry> iterator() {
        return new VolumeIterator(volume, session, asyncIterable.iterator());
    }

    /**
     * Iterator implementation that reads entries from FoundationDB and materializes them
     * by fetching the actual data from the volume's segment storage.
     */
    private static class VolumeIterator implements Iterator<VolumeEntry> {
        private final Volume volume;
        private final VolumeSession session;
        private final AsyncIterator<KeyValue> asyncIterator;

        VolumeIterator(Volume volume, VolumeSession session, AsyncIterator<KeyValue> asyncIterator) {
            this.volume = volume;
            this.session = session;
            this.asyncIterator = asyncIterator;
        }

        /**
         * Returns {@code true} if the iteration has more elements.
         * (In other words, returns {@code true} if {@link #next} would
         * return an element rather than throwing an exception.)
         *
         * @return {@code true} if the iteration has more elements
         */
        @Override
        public boolean hasNext() {
            return asyncIterator.hasNext();
        }

        /**
         * Returns the next element in the iteration.
         *
         * @return the next element in the iteration
         * @throws NoSuchElementException if the iteration has no more elements
         */
        @Override
        public VolumeEntry next() {
            KeyValue keyValue = asyncIterator.next();
            Versionstamp key = (Versionstamp) volume.getConfig().subspace().unpack(keyValue.getKey()).get(2);
            byte[] rawMetadata = keyValue.getValue();
            EntryMetadata entryMetadata = EntryMetadata.decode(rawMetadata);
            try {
                ByteBuffer entry = volume.getByEntryMetadata(session.prefix(), key, entryMetadata);
                return new VolumeEntry(new VersionstampedEntry(key, entry), rawMetadata);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
