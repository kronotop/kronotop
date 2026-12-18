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

/**
 * Wraps a FoundationDB transaction and keeps two things in the given subspace: the latest value of each key and
 * a history of its writes. A transaction opened at a version reads the history as of that version.
 *
 * <p>A transaction at the latest version differs from a plain FoundationDB transaction:
 * <ul>
 *   <li>The history stores {@code set}, {@code clear}, {@code SET_VERSIONSTAMPED_KEY} and
 *   {@code SET_VERSIONSTAMPED_VALUE}. Other mutation types change the latest value only, so a transaction opened
 *   at a version does not see them.</li>
 *   <li>A range clear reads the range first and writes one history entry per key it removes. Its cost grows with
 *   the number of keys, and the read adds a conflict range on it.</li>
 *   <li>Keys must be packed tuples, and keys of the same kind must have the same number of elements. Otherwise
 *   the history entries of two keys can mix, and a read at a version returns wrong results.</li>
 *   <li>{@code getMappedRange} runs the mapper on the stored keys, which start with the subspace prefix. It
 *   returns the mapped entries as FoundationDB stores them.</li>
 *   <li>History entries are written in the same transaction, so it reaches the FoundationDB size limit
 *   sooner.</li>
 * </ul>
 *
 * <p>A transaction opened at a version is read-only:
 * <ul>
 *   <li>Writes throw {@code IllegalStateException}.</li>
 *   <li>{@code watch}, {@code getMappedRange}, {@code getEstimatedRangeSizeBytes}, {@code getRangeSplitPoints}
 *   and {@code getBlobGranuleRanges} throw {@code UnsupportedOperationException}.</li>
 *   <li>Range reads ignore the {@code StreamingMode}.</li>
 *   <li>Reads are snapshot reads and add no read conflict ranges. {@code isSnapshot} returns {@code true}.</li>
 * </ul>
 */
public class BranchTransaction extends BranchReadTransaction<Transaction> implements Transaction {
    public static final long LATEST_VERSION = -1;
    private final static byte[] NULL_BYTES = new byte[]{};

    private long nextSequence;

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

    // FoundationDB reads the offset from the last 4 bytes of the key.
    private static byte[] appendOffset(byte[] packedKey, int offset) {
        return ByteBuffer.allocate(packedKey.length + Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .put(packedKey)
                .putInt(offset)
                .array();
    }

    // FoundationDB writes the versionstamp at the given offset of the user key. An offset equal to the key length puts
    // the versionstamp into the stamp of the history key.
    private void writeHistory(byte[] key, int stampOffset, long flags, byte[] value) {
        long suffix = (getNextSequence() << 2) | flags;
        byte[] historyKey = HistoryKey.pack(historyPrefix, key, stampOffset, suffix);
        tr.mutate(MutationType.SET_VERSIONSTAMPED_KEY, appendOffset(historyKey, historyPrefix.length + stampOffset), value);
    }

    private void setVersionstampedKey(byte[] keyWithOffset, byte[] value) {
        int keyLength = keyWithOffset.length - Integer.BYTES;
        if (keyLength < HistoryKey.VERSIONSTAMP_LENGTH) {
            throw new IllegalArgumentException("Key is too short for a versionstamp");
        }
        // FoundationDB cannot detect a wrong offset here, because after packing the offset can still point into the
        // prefix or the stamp.
        int offset = ByteBuffer.wrap(keyWithOffset).order(ByteOrder.LITTLE_ENDIAN).getInt(keyLength);
        if (offset < 0 || offset > keyLength - HistoryKey.VERSIONSTAMP_LENGTH) {
            throw new IllegalArgumentException("Invalid versionstamp offset: '" + offset + "'");
        }

        byte[] key = Arrays.copyOf(keyWithOffset, keyLength);
        tr.mutate(MutationType.SET_VERSIONSTAMPED_KEY,
                appendOffset(packKey(key), latestPrefix.length + offset), value);
        writeHistory(key, offset, HistoryKey.ALIVE, value);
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
        tr.set(packKey(key), value);
        writeHistory(key, key.length, HistoryKey.ALIVE, value);
    }

    @Override
    public void clear(byte[] key) {
        checkWritable();
        tr.clear(packKey(key));
        writeHistory(key, key.length, HistoryKey.DEAD, NULL_BYTES);
    }

    @Override
    public void clear(byte[] beginKey, byte[] endKey) {
        checkWritable();
        for (KeyValue entry : getRange(beginKey, endKey, ROW_LIMIT_UNLIMITED, true)) {
            writeHistory(entry.getKey(), entry.getKey().length, HistoryKey.DEAD, NULL_BYTES);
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
            tr.mutate(optype, packKey(key), param);
            writeHistory(key, key.length, HistoryKey.ALIVE | HistoryKey.STAMPED_VALUE, param);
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
        // FoundationDB returns a new transaction object for the retry, so the retry gets a new instance.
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
