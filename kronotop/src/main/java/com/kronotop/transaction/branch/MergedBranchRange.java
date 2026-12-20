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

package com.kronotop.transaction.branch;

import com.apple.foundationdb.KeyValue;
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
import java.util.concurrent.Executor;

// Merges the sources of a range read into one range. For a key that several sources hold, the entry of the first of
// them is used. A key whose entry is not alive is left out, and the limit counts only the keys that are returned.
final class MergedBranchRange implements AsyncIterable<KeyValue> {
    private final List<AsyncIterable<Entry>> sources;
    private final int limit;
    private final boolean reverse;
    private final Executor executor;

    // The sources are ordered from the top layer to the oldest ancestor. Each source returns its keys in the order of
    // the read, and each key once.
    MergedBranchRange(List<AsyncIterable<Entry>> sources, int limit, boolean reverse, Executor executor) {
        this.sources = sources;
        this.limit = limit;
        this.reverse = reverse;
        this.executor = executor;
    }

    private int compare(byte[] left, byte[] right) {
        int result = ByteArrayUtil.compareUnsigned(left, right);
        return reverse ? -result : result;
    }

    @Override
    public @NonNull AsyncIterator<KeyValue> iterator() {
        return new MergeIterator();
    }

    @Override
    public CompletableFuture<List<KeyValue>> asList() {
        return AsyncUtil.collect(this, executor);
    }

    // What a source says about a key. The value of an entry that is not alive is null.
    record Entry(byte[] key, byte[] value, boolean alive) {
    }

    private final class MergeIterator implements AsyncIterator<KeyValue> {
        private final List<AsyncIterator<Entry>> iterators = sources.stream().map(AsyncIterable::iterator).toList();
        // The next entry of each source. A head is null until it is read, and after the source has no more entries.
        private final Entry[] heads = new Entry[iterators.size()];
        private final boolean[] finished = new boolean[iterators.size()];
        private KeyValue nextEntry;
        private int count;
        private boolean exhausted;
        private boolean cancelled;
        private CompletableFuture<Boolean> nextFuture;

        private synchronized void setHead(int index, boolean hasNext) {
            if (hasNext) {
                heads[index] = iterators.get(index).next();
            } else {
                finished[index] = true;
            }
        }

        // Reads the missing heads, then merges them. Returns true if the heads must be read again.
        private synchronized CompletableFuture<Boolean> readHeads() {
            List<CompletableFuture<Void>> reads = new ArrayList<>();
            for (int i = 0; i < heads.length; i++) {
                if (heads[i] == null && !finished[i]) {
                    int index = i;
                    reads.add(iterators.get(i).onHasNext().thenAccept(hasNext -> setHead(index, hasNext)));
                }
            }
            return AsyncUtil.whenAll(reads).thenApply(ignored -> merge());
        }

        // Takes the first key of the heads. Returns true if its entry is not alive, so the next key must be read.
        private synchronized boolean merge() {
            int winner = -1;
            for (int i = 0; i < heads.length; i++) {
                // On equal keys the earlier source stays the winner.
                if (heads[i] != null && (winner < 0 || compare(heads[i].key(), heads[winner].key()) < 0)) {
                    winner = i;
                }
            }
            if (winner < 0) {
                exhausted = true;
                return false;
            }

            Entry entry = heads[winner];
            assert entry != null;
            for (int i = winner; i < heads.length; i++) {
                if (heads[i] != null) {
                    if (Arrays.equals(heads[i].key(), entry.key())) {
                        heads[i] = null;
                    }
                }
            }
            if (!entry.alive()) {
                return !cancelled;
            }

            nextEntry = new KeyValue(entry.key(), entry.value());
            count++;
            if (count == limit) {
                exhausted = true;
                iterators.forEach(AsyncIterator::cancel);
            }
            return false;
        }

        private synchronized boolean hasEntry() {
            return nextEntry != null;
        }

        @Override
        public synchronized CompletableFuture<Boolean> onHasNext() {
            if (cancelled) {
                throw new CancellationException();
            }
            if (hasEntry()) {
                return AsyncUtil.READY_TRUE;
            }
            if (exhausted) {
                return AsyncUtil.READY_FALSE;
            }
            if (nextFuture == null || nextFuture.isDone()) {
                nextFuture = AsyncUtil.whileTrue(this::readHeads, executor).thenApply(ignored -> hasEntry());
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
                KeyValue entry = nextEntry;
                nextEntry = null;
                return entry;
            }
        }

        @Override
        public synchronized void cancel() {
            cancelled = true;
            if (nextFuture != null) {
                nextFuture.cancel(true);
            }
            iterators.forEach(AsyncIterator::cancel);
        }
    }
}
