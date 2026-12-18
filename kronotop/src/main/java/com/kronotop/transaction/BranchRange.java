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

package com.kronotop.transaction;

import com.apple.foundationdb.KeySelector;
import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.ReadTransaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncIterator;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import org.jspecify.annotations.NonNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

final class BranchRange implements AsyncIterable<KeyValue> {
    // Must be at least 2. A block can start with the last entry of the previous block.
    static final int BLOCK_SIZE = 1000;

    private final byte[] prefix;
    private final ReadTransaction tr;
    private final long version;
    private final byte[] beginKey;
    private final boolean beginExclusive;
    private final byte[] endKey;
    private final boolean endInclusive;
    private final int limit;
    private final boolean reverse;

    // The offset of both selectors must be 1.
    BranchRange(byte[] prefix, ReadTransaction tr, long version, KeySelector begin, KeySelector end, int limit, boolean reverse) {
        this.prefix = prefix;
        this.tr = tr;
        this.version = version;
        this.beginKey = begin.getKey();
        this.beginExclusive = begin.orEqual();
        this.endKey = end.getKey();
        this.endInclusive = end.orEqual();
        this.limit = limit;
        this.reverse = reverse;
    }

    private KeySelector firstEntryOf(byte[] key) {
        return KeySelector.firstGreaterOrEqual(ByteArrayUtil.join(prefix, key));
    }

    private KeySelector afterLastEntryOf(byte[] key) {
        return KeySelector.firstGreaterOrEqual(HistoryKey.end(prefix, key));
    }

    private boolean isVisible(HistoryKey historyKey) {
        return historyKey.version() <= version;
    }

    private byte[] visibleEnd(byte[] key) {
        return HistoryKey.visibleEnd(prefix, key, version);
    }

    // A block can hold entries of keys outside the range, because the stamp bytes are part of the sort order.
    private boolean isInRange(byte[] key) {
        int toBegin = ByteArrayUtil.compareUnsigned(key, beginKey);
        if (toBegin < 0 || (toBegin == 0 && beginExclusive)) {
            return false;
        }
        int toEnd = ByteArrayUtil.compareUnsigned(key, endKey);
        return toEnd < 0 || (toEnd == 0 && endInclusive);
    }

    @Override
    public @NonNull AsyncIterator<KeyValue> iterator() {
        return new BlockIterator();
    }

    @Override
    public CompletableFuture<List<KeyValue>> asList() {
        return AsyncUtil.collect(this, tr.getExecutor());
    }

    private final class BlockIterator implements AsyncIterator<KeyValue> {
        private final List<KeyValue> liveEntries = new ArrayList<>();
        private int index;
        private int liveCount;
        private KeySelector blockBegin = firstEntryOf(beginKey);
        private KeySelector blockEnd = endInclusive ? afterLastEntryOf(endKey) : firstEntryOf(endKey);
        private boolean exhausted;
        private boolean cancelled;
        private CompletableFuture<Boolean> nextFuture;

        private CompletableFuture<Boolean> readBlock() {
            return BranchRangeCache.getRange(tr, blockBegin, blockEnd, BLOCK_SIZE, reverse, version)
                    .thenApply(this::processBlock);
        }

        // Returns true if another block must be read to find a live entry.
        private synchronized boolean processBlock(List<KeyValue> entries) {
            liveEntries.clear();
            index = 0;
            exhausted = entries.size() < BLOCK_SIZE;
            if (reverse) {
                processReverse(entries);
            } else {
                processForward(entries);
            }
            return liveEntries.isEmpty() && !exhausted && !cancelled;
        }

        private void addLiveEntry(byte[] key, byte[] value) {
            if (limit != ReadTransaction.ROW_LIMIT_UNLIMITED && liveCount == limit) {
                return;
            }
            if (!isInRange(key)) {
                return;
            }
            liveEntries.add(new KeyValue(key, value));
            liveCount++;
            if (liveCount == limit) {
                exhausted = true;
            }
        }

        private void processReverse(List<KeyValue> entries) {
            byte[] key = null;
            boolean resolved = false;
            for (KeyValue entry : entries) {
                HistoryKey historyKey = HistoryKey.unpack(prefix, entry.getKey());
                byte[] currentKey = historyKey.key();
                if (!Arrays.equals(key, currentKey)) {
                    key = currentKey;
                    resolved = false;
                }
                // In reverse order, the first visible entry of a key is its latest visible one.
                if (!resolved && isVisible(historyKey)) {
                    resolved = true;
                    if (historyKey.isAlive()) {
                        addLiveEntry(key, historyKey.value(entry.getValue()));
                    }
                }
                // An entry with a versionstamp in its key is the oldest entry of that key, so no older entry is left to
                // check. If it is invisible and the key stays unresolved, the next block can read it again, because it
                // sorts before the visible end of the key at every version.
                if (historyKey.isStampedKey()) {
                    resolved = true;
                }
            }
            if (!exhausted) {
                // If the last key is resolved, the next block skips its older entries. If not, the next block starts
                // from its latest visible entry.
                blockEnd = resolved ? firstEntryOf(key) : KeySelector.firstGreaterOrEqual(visibleEnd(key));
            }
        }

        private void processForward(List<KeyValue> entries) {
            byte[] key = null;
            byte[] value = null;
            boolean alive = false;
            boolean visible = false;
            for (KeyValue entry : entries) {
                HistoryKey historyKey = HistoryKey.unpack(prefix, entry.getKey());
                byte[] currentKey = historyKey.key();
                if (!Arrays.equals(key, currentKey)) {
                    if (alive) {
                        addLiveEntry(key, value);
                    }
                    key = currentKey;
                    alive = false;
                }
                visible = isVisible(historyKey);
                if (visible) {
                    value = historyKey.value(entry.getValue());
                    alive = historyKey.isAlive();
                }
            }

            if (!exhausted && visible) {
                // The last key may have newer visible entries after this block. The next block starts from the latest
                // visible one and skips the older ones.
                blockBegin = KeySelector.lastLessThan(visibleEnd(key));
                return;
            }
            if (alive) {
                addLiveEntry(key, value);
            }
            if (!exhausted) {
                // The rest of the last key is invisible. The next block starts from the next key.
                blockBegin = afterLastEntryOf(key);
            }
        }

        private synchronized boolean hasLiveEntry() {
            return index < liveEntries.size();
        }

        @Override
        public synchronized CompletableFuture<Boolean> onHasNext() {
            if (cancelled) {
                throw new CancellationException();
            }
            if (hasLiveEntry()) {
                return AsyncUtil.READY_TRUE;
            }
            if (exhausted) {
                return AsyncUtil.READY_FALSE;
            }
            if (nextFuture == null || nextFuture.isDone()) {
                nextFuture = AsyncUtil.whileTrue(this::readBlock, tr.getExecutor()).thenApply(ignored -> hasLiveEntry());
            }
            return nextFuture;
        }

        @Override
        public boolean hasNext() {
            return onHasNext().join();
        }

        @Override
        public KeyValue next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            synchronized (this) {
                return liveEntries.get(index++);
            }
        }

        @Override
        public synchronized void cancel() {
            cancelled = true;
            if (nextFuture != null) {
                nextFuture.cancel(true);
            }
        }
    }
}
