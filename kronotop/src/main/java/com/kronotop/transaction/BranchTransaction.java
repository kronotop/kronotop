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

import com.apple.foundationdb.*;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.Context;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Function;

public class BranchTransaction implements Transaction {
    public static final long LATEST_VERSION = -1;
    private static final byte HISTORY_PREFIX = 0x58;
    private final Subspace history;
    private final DirectorySubspace subspace;
    private final Transaction tr;
    private final long version;
    private final static long ALIVE = 1;
    private final static long DEAD = 0;
    private final static byte[] NULL_BYTES = new byte[]{};

    private long nextSequence;

    BranchTransaction(DirectorySubspace subspace, Transaction tr, long version) {
        this.tr = tr;
        this.subspace = subspace;
        this.history = subspace.subspace(Tuple.from(HISTORY_PREFIX));
        this.version = version;
    }

    public BranchTransaction(Context context, DirectorySubspace subspace, long version) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, tr, version);
    }

    public BranchTransaction(Context context, DirectorySubspace subspace) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, tr, LATEST_VERSION);
    }

    private boolean isLatestVersion() {
        return version == LATEST_VERSION;
    }

    private long getNextSequence() {
        return ++nextSequence;
    }

    private byte[] packKey(byte[] key) {
        return subspace.pack(key);
    }

    private byte[] unpackKey(byte[] packedKey) {
        return subspace.unpack(packedKey).getBytes(0);
    }

    private byte[] packMvccKey(byte[] key, long aliveness) {
        long version = VersionClock.next();
        long suffix = (getNextSequence() << 1) | aliveness;
        return history.pack(Tuple.from(key, version, suffix));
    }

    static boolean isAlive(Tuple mvccKey) {
        return (mvccKey.getLong(2) & 1) == ALIVE;
    }

    // Entries of the key with a version up to the given one sort before this bound. Newer entries sort after it.
    static byte[] visibleEnd(Subspace history, byte[] key, long version) {
        return history.range(Tuple.from(key, version)).end;
    }

    private void checkWritable() {
        if (!isLatestVersion()) {
            throw new IllegalStateException("Cannot write to a transaction opened at version '" + version + "'");
        }
    }

    private void checkSupportedAtVersion() {
        if (!isLatestVersion()) {
            throw new UnsupportedOperationException("Not supported in a transaction opened at version '" + version + "'");
        }
    }

    @Override
    public void addReadConflictRange(byte[] keyBegin, byte[] keyEnd) {
        tr.addReadConflictRange(packKey(keyBegin), packKey(keyEnd));
    }

    @Override
    public void addReadConflictKey(byte[] key) {
        tr.addReadConflictKey(packKey(key));
    }

    @Override
    public void addWriteConflictRange(byte[] keyBegin, byte[] keyEnd) {
        tr.addWriteConflictRange(packKey(keyBegin), packKey(keyEnd));
    }

    @Override
    public void addWriteConflictKey(byte[] key) {
        tr.addWriteConflictKey(packKey(key));
    }

    @Override
    public void set(byte[] key, byte[] value) {
        checkWritable();
        tr.set(packKey(key), value);
        tr.set(packMvccKey(key, ALIVE), value);
    }

    @Override
    public void clear(byte[] key) {
        checkWritable();
        tr.clear(packKey(key));
        tr.set(packMvccKey(key, DEAD), NULL_BYTES);
    }

    @Override
    public void clear(byte[] beginKey, byte[] endKey) {
        checkWritable();
        for (KeyValue entry : getRange(beginKey, endKey, ROW_LIMIT_UNLIMITED, true)) {
            tr.set(packMvccKey(entry.getKey(), DEAD), NULL_BYTES);
        }
        // Must run after the loop. The loop reads the keys that this call removes.
        tr.clear(packKey(beginKey), packKey(endKey));
    }

    @Override
    public void clear(Range range) {
        clear(range.begin, range.end);
    }

    @Override
    public void clearRangeStartsWith(byte[] prefix) {
        clear(Range.startsWith(prefix));
    }

    @Override
    public void mutate(MutationType optype, byte[] key, byte[] param) {

    }

    @Override
    public CompletableFuture<Void> commit() {
        return tr.commit();
    }

    @Override
    public Long getCommittedVersion() {
        return tr.getCommittedVersion();
    }

    @Override
    public CompletableFuture<byte[]> getVersionstamp() {
        return tr.getVersionstamp();
    }

    @Override
    public CompletableFuture<Long> getApproximateSize() {
        return tr.getApproximateSize();
    }

    @Override
    public CompletableFuture<Transaction> onError(Throwable e) {
        return tr.onError(e);
    }

    @Override
    public void cancel() {
        tr.cancel();
    }

    @Override
    public CompletableFuture<Void> watch(byte[] key) throws FDBException {
        checkSupportedAtVersion();
        return tr.watch(packKey(key));
    }

    @Override
    public Database getDatabase() {
        return tr.getDatabase();
    }

    @Override
    public <T> T run(Function<? super Transaction, T> retryable) {
        return retryable.apply(this);
    }

    @Override
    public <T> CompletableFuture<T> runAsync(Function<? super Transaction, ? extends CompletableFuture<T>> retryable) {
        return retryable.apply(this);
    }

    @Override
    public void close() {
        tr.close();
    }

    @Override
    public boolean isSnapshot() {
        return tr.isSnapshot();
    }

    @Override
    public ReadTransaction snapshot() {
        return null;
    }

    @Override
    public CompletableFuture<Long> getReadVersion() {
        return tr.getReadVersion();
    }

    @Override
    public void setReadVersion(long version) {
        tr.setReadVersion(version);
    }

    @Override
    public boolean addReadConflictRangeIfNotSnapshot(byte[] keyBegin, byte[] keyEnd) {
        return tr.addReadConflictRangeIfNotSnapshot(packKey(keyBegin), packKey(keyEnd));
    }

    @Override
    public boolean addReadConflictKeyIfNotSnapshot(byte[] key) {
        return tr.addReadConflictKeyIfNotSnapshot(packKey(key));
    }

    @Override
    public CompletableFuture<byte[]> get(byte[] key) {
        if (isLatestVersion()) {
            return tr.get(packKey(key));
        }

        byte[] begin = history.range(Tuple.from((Object) key)).begin;
        byte[] end = visibleEnd(history, key, version);
        return tr.getRange(begin, end, 1, true).asList().thenApply(entries -> {
            if (entries.isEmpty()) {
                return null;
            }
            KeyValue entry = entries.getFirst();
            return isAlive(history.unpack(entry.getKey())) ? entry.getValue() : null;
        });
    }

    @Override
    public CompletableFuture<byte[]> getKey(KeySelector selector) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit, boolean reverse) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit, boolean reverse, StreamingMode mode) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end) {
        return getRange(begin, end, ROW_LIMIT_UNLIMITED, false);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit) {
        return getRange(begin, end, limit, false);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit, boolean reverse) {
        return getRange(begin, end, limit, reverse, StreamingMode.ITERATOR);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit, boolean reverse, StreamingMode mode) {
        if (begin == null || end == null) {
            throw new IllegalArgumentException("Keys cannot be null");
        }
        if (limit < 0) {
            throw new IllegalArgumentException("Limit cannot be negative");
        }

        if (isLatestVersion()) {
            AsyncIterable<KeyValue> entries = tr.getRange(packKey(begin), packKey(end), limit, reverse, mode);
            return AsyncUtil.mapIterable(entries,
                    entry -> new KeyValue(unpackKey(entry.getKey()), entry.getValue())
            );
        }
        return new BranchRange(history, tr, version, begin, end, limit, reverse);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range) {
        return getRange(range.begin, range.end);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit) {
        return getRange(range.begin, range.end, limit);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit, boolean reverse) {
        return getRange(range.begin, range.end, limit, reverse);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit, boolean reverse, StreamingMode mode) {
        return getRange(range.begin, range.end, limit, reverse, mode);
    }

    @Override
    public AsyncIterable<MappedKeyValue> getMappedRange(KeySelector begin, KeySelector end, byte[] mapper, int limit, boolean reverse, StreamingMode mode) {
        return null;
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(byte[] begin, byte[] end) {
        checkSupportedAtVersion();
        return tr.getEstimatedRangeSizeBytes(packKey(begin), packKey(end));
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(Range range) {
        return getEstimatedRangeSizeBytes(range.begin, range.end);
    }

    @Override
    public CompletableFuture<KeyArrayResult> getRangeSplitPoints(byte[] begin, byte[] end, long chunkSize) {
        return null;
    }

    @Override
    public CompletableFuture<KeyArrayResult> getRangeSplitPoints(Range range, long chunkSize) {
        return null;
    }

    @Override
    public CompletableFuture<KeyRangeArrayResult> getBlobGranuleRanges(byte[] begin, byte[] end, int rowLimit) {
        return null;
    }

    @Override
    public TransactionOptions options() {
        return tr.options();
    }

    @Override
    public <T> T read(Function<? super ReadTransaction, T> retryable) {
        return retryable.apply(this);
    }

    @Override
    public <T> CompletableFuture<T> readAsync(Function<? super ReadTransaction, ? extends CompletableFuture<T>> retryable) {
        return retryable.apply(this);
    }

    @Override
    public Executor getExecutor() {
        return tr.getExecutor();
    }
}
