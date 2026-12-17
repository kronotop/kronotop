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
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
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

    private final DirectorySubspace subspace;
    private final ReadTransaction tr;
    private final KeySelector begin;
    private final KeySelector end;
    private final int limit;
    private final boolean reverse;

    BranchRange(DirectorySubspace subspace, ReadTransaction tr, byte[] begin, byte[] end, int limit, boolean reverse) {
        this.subspace = subspace;
        this.tr = tr;
        this.begin = firstEntryOf(begin);
        this.end = firstEntryOf(end);
        this.limit = limit;
        this.reverse = reverse;
    }

    private KeySelector firstEntryOf(byte[] key) {
        return KeySelector.firstGreaterOrEqual(subspace.pack(Tuple.from((Object) key)));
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
        private KeySelector blockBegin = begin;
        private KeySelector blockEnd = end;
        private boolean exhausted;
        private boolean cancelled;
        private CompletableFuture<Boolean> nextFuture;

        private CompletableFuture<Boolean> readBlock() {
            return tr.getRange(blockBegin, blockEnd, BLOCK_SIZE, reverse).asList().thenApply(this::processBlock);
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
            liveEntries.add(new KeyValue(key, value));
            liveCount++;
            if (liveCount == limit) {
                exhausted = true;
            }
        }

        private void processReverse(List<KeyValue> entries) {
            byte[] previousKey = null;
            for (KeyValue entry : entries) {
                Tuple mvccKey = subspace.unpack(entry.getKey());
                byte[] key = mvccKey.getBytes(0);
                // In reverse order, the first entry of a key is its latest one.
                if (!Arrays.equals(key, previousKey) && BranchTransaction.isAlive(mvccKey)) {
                    addLiveEntry(key, entry.getValue());
                }
                previousKey = key;
            }
            if (!exhausted) {
                // The next block ends before the last key and skips its older entries.
                blockEnd = firstEntryOf(previousKey);
            }
        }

        private void processForward(List<KeyValue> entries) {
            byte[] key = null;
            byte[] value = null;
            boolean alive = false;
            for (KeyValue entry : entries) {
                Tuple mvccKey = subspace.unpack(entry.getKey());
                byte[] currentKey = mvccKey.getBytes(0);
                if (alive && !Arrays.equals(key, currentKey)) {
                    addLiveEntry(key, value);
                }
                key = currentKey;
                value = entry.getValue();
                alive = BranchTransaction.isAlive(mvccKey);
            }

            if (!exhausted) {
                // The block may end before the newest entry of its last key. The next block starts from that entry
                // and skips the older ones.
                blockBegin = KeySelector.lastLessThan(subspace.range(Tuple.from((Object) key)).end);
            } else if (alive) {
                addLiveEntry(key, value);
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
