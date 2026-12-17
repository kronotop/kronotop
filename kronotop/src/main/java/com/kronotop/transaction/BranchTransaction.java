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
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.Context;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

public class BranchTransaction extends BranchReadTransaction<Transaction> implements Transaction {
    public static final long LATEST_VERSION = -1;
    private final static byte[] NULL_BYTES = new byte[]{};

    // FoundationDB writes a 10-byte versionstamp. The user version of a tuple versionstamp is not part of it.
    private final static int VERSIONSTAMP_LENGTH = 10;

    private long nextSequence;

    // The history version of all writes in this transaction. It is 0 until the first write.
    private long writeVersion;

    BranchTransaction(DirectorySubspace subspace, Transaction tr, long version) {
        super(subspace, tr, version);
    }

    public BranchTransaction(Context context, DirectorySubspace subspace, long version) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, tr, version);
    }

    public BranchTransaction(Context context, DirectorySubspace subspace) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, tr, LATEST_VERSION);
    }

    private long getNextSequence() {
        return ++nextSequence;
    }

    private long getWriteVersion() {
        // Do not take the version in the constructor. Another transaction could then commit the same key with a higher
        // version before this one reads and overwrites it, and history reads would return the older value.
        if (writeVersion == 0) {
            writeVersion = VersionClock.next();
        }
        return writeVersion;
    }

    private byte[] packMvccKey(byte[] key, long aliveness) {
        long suffix = (getNextSequence() << 1) | aliveness;
        return HistoryKey.pack(historyPrefix, key, getWriteVersion(), suffix);
    }

    private byte[] packWriteKey(byte[] key) {
        byte[] packedKey = packKey(key);
        // Concurrent writes to the same key must conflict. Otherwise, the transaction with the lower history version
        // can commit last, and history reads return a stale value.
        //
        // IMPORTANT NOTE: This can still happen if the transaction has not read anything before its first write, because
        // FoundationDB then takes the read version after the history version.
        tr.addReadConflictKey(packedKey);
        return packedKey;
    }

    // FoundationDB reads the offset from the last 4 bytes of the key.
    private static byte[] appendOffset(byte[] packedKey, int offset) {
        return ByteBuffer.allocate(packedKey.length + Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .put(packedKey)
                .putInt(offset)
                .array();
    }

    private void setVersionstampedKey(byte[] keyWithOffset, byte[] value) {
        int keyLength = keyWithOffset.length - Integer.BYTES;
        if (keyLength < VERSIONSTAMP_LENGTH) {
            throw new IllegalArgumentException("Key is too short for a versionstamp");
        }
        // FoundationDB cannot detect a wrong offset here, because after packing the offset can still point into the
        // prefix or the version.
        int offset = ByteBuffer.wrap(keyWithOffset).order(ByteOrder.LITTLE_ENDIAN).getInt(keyLength);
        if (offset < 0 || offset > keyLength - VERSIONSTAMP_LENGTH) {
            throw new IllegalArgumentException("Invalid versionstamp offset: '" + offset + "'");
        }

        byte[] key = Arrays.copyOf(keyWithOffset, keyLength);
        tr.mutate(MutationType.SET_VERSIONSTAMPED_KEY,
                appendOffset(packKey(key), latestPrefix.length + offset), value);
        tr.mutate(MutationType.SET_VERSIONSTAMPED_KEY,
                appendOffset(packMvccKey(key, HistoryKey.ALIVE), historyPrefix.length + offset), value);
    }

    private void checkWritable() {
        if (!isLatestVersion()) {
            throw new IllegalStateException("Cannot write to a transaction opened at version '" + version + "'");
        }
    }

    @Override
    public ReadTransaction snapshot() {
        return new BranchSnapshot(subspace, tr.snapshot(), version);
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
        tr.set(packWriteKey(key), value);
        tr.set(packMvccKey(key, HistoryKey.ALIVE), value);
    }

    @Override
    public void clear(byte[] key) {
        checkWritable();
        tr.clear(packWriteKey(key));
        tr.set(packMvccKey(key, HistoryKey.DEAD), NULL_BYTES);
    }

    @Override
    public void clear(byte[] beginKey, byte[] endKey) {
        checkWritable();
        for (KeyValue entry : getRange(beginKey, endKey, ROW_LIMIT_UNLIMITED, true)) {
            tr.set(packMvccKey(entry.getKey(), HistoryKey.DEAD), NULL_BYTES);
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
        checkWritable();
        if (optype == MutationType.SET_VERSIONSTAMPED_KEY) {
            setVersionstampedKey(key, param);
            return;
        }
        if (optype == MutationType.SET_VERSIONSTAMPED_VALUE) {
            tr.mutate(optype, packWriteKey(key), param);
            tr.mutate(optype, packMvccKey(key, HistoryKey.ALIVE), param);
            return;
        }
        // The history does not store the other mutation types, because FoundationDB computes their results after the
        // commit. A read at a version does not see them.
        tr.mutate(optype, packKey(key), param);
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
        // The retry needs a new history version, so it gets a new instance.
        return tr.onError(e).thenApply(retry -> new BranchTransaction(subspace, retry, version));
    }

    @Override
    public void cancel() {
        tr.cancel();
    }

    @Override
    public CompletableFuture<Void> watch(byte[] key) throws FDBException {
        // A past read has no meaningful result. Past values never change.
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

    private static final class BranchSnapshot extends BranchReadTransaction<ReadTransaction> {
        private BranchSnapshot(DirectorySubspace subspace, ReadTransaction tr, long version) {
            super(subspace, tr, version);
        }

        @Override
        public ReadTransaction snapshot() {
            return this;
        }
    }
}
