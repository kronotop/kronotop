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
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.Context;

import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Function;

public class BranchTransaction implements Transaction {
    private final DirectorySubspace subspace;
    private final Transaction tr;
    private final static long ALIVE = 1;
    private final static long DEAD = 0;
    private final static byte[] NULL_BYTES = new byte[]{};

    private long nextSequence;

    public BranchTransaction(DirectorySubspace subspace, Transaction tr) {
        this.subspace = subspace;
        this.tr = tr;
    }

    public BranchTransaction(Context context, DirectorySubspace subspace) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, tr);
    }

    private long getNextSequence() {
        return ++nextSequence;
    }

    private byte[] packMvccKey(byte[] key, long aliveness) {
        long version = VersionClock.next();
        long suffix = (getNextSequence() << 1) | aliveness;
        return subspace.pack(Tuple.from(key, version, suffix));
    }

    static boolean isAlive(Tuple mvccKey) {
        return (mvccKey.getLong(2) & 1) == ALIVE;
    }

    @Override
    public void addReadConflictRange(byte[] keyBegin, byte[] keyEnd) {

    }

    @Override
    public void addReadConflictKey(byte[] key) {

    }

    @Override
    public void addWriteConflictRange(byte[] keyBegin, byte[] keyEnd) {

    }

    @Override
    public void addWriteConflictKey(byte[] key) {

    }

    @Override
    public void set(byte[] key, byte[] value) {
        tr.set(packMvccKey(key, ALIVE), value);
    }

    @Override
    public void clear(byte[] key) {
        tr.set(packMvccKey(key, DEAD), NULL_BYTES);
    }

    @Override
    public void clear(byte[] beginKey, byte[] endKey) {
        if (beginKey == null || endKey == null) {
            throw new IllegalArgumentException("Keys cannot be null");
        }
        byte[] begin = subspace.pack(Tuple.from((Object) beginKey));
        byte[] end = subspace.pack(Tuple.from((Object) endKey));
        byte[] previousKey = null;
        // In reverse order, the first entry of a key is its latest one.
        for (KeyValue entry : tr.getRange(begin, end, ROW_LIMIT_UNLIMITED, true)) {
            Tuple mvccKey = subspace.unpack(entry.getKey());
            byte[] key = mvccKey.getBytes(0);
            if (!Arrays.equals(key, previousKey) && isAlive(mvccKey)) {
                clear(key);
            }
            previousKey = key;
        }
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
        return null;
    }

    @Override
    public Database getDatabase() {
        return tr.getDatabase();
    }

    @Override
    public <T> T run(Function<? super Transaction, T> retryable) {
        return null;
    }

    @Override
    public <T> CompletableFuture<T> runAsync(Function<? super Transaction, ? extends CompletableFuture<T>> retryable) {
        return null;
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
        return false;
    }

    @Override
    public boolean addReadConflictKeyIfNotSnapshot(byte[] key) {
        return false;
    }

    @Override
    public CompletableFuture<byte[]> get(byte[] key) {
        Range range = subspace.range(Tuple.from((Object) key));
        return tr.getRange(range, 1, true).asList().thenApply(entries -> {
            if (entries.isEmpty()) {
                return null;
            }
            KeyValue entry = entries.getFirst();
            return isAlive(subspace.unpack(entry.getKey())) ? entry.getValue() : null;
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
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit, boolean reverse) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(byte[] begin, byte[] end, int limit, boolean reverse, StreamingMode mode) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit, boolean reverse) {
        return null;
    }

    @Override
    public AsyncIterable<KeyValue> getRange(Range range, int limit, boolean reverse, StreamingMode mode) {
        return null;
    }

    @Override
    public AsyncIterable<MappedKeyValue> getMappedRange(KeySelector begin, KeySelector end, byte[] mapper, int limit, boolean reverse, StreamingMode mode) {
        return null;
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(byte[] begin, byte[] end) {
        return null;
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(Range range) {
        return null;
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
        return null;
    }

    @Override
    public <T> CompletableFuture<T> readAsync(Function<? super ReadTransaction, ? extends CompletableFuture<T>> retryable) {
        return null;
    }

    @Override
    public Executor getExecutor() {
        return tr.getExecutor();
    }
}
