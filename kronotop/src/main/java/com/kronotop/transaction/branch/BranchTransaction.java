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

import com.apple.foundationdb.*;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.Context;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Wraps a FoundationDB transaction and keeps the latest value of each key and a history of its writes in the given
 * subspace. A transaction opened at a version reads the subspace as of that version and is read-only. A transaction
 * opened with ancestors reads a key from its own subspace first, then from the nearest ancestor up to the oldest one.
 */
public class BranchTransaction extends BranchReadTransaction<Transaction> implements Transaction {
    public static final long LATEST_VERSION = -1;
    private final static byte[] NULL_BYTES = new byte[]{};

    private long nextSequence;

    BranchTransaction(DirectorySubspace subspace, List<Ancestor> ancestors, Transaction tr, long version) {
        super(subspace, ancestors, tr, version);
    }

    BranchTransaction(DirectorySubspace subspace, Transaction tr, long version) {
        this(subspace, List.of(), tr, version);
    }

    public BranchTransaction(Context context, DirectorySubspace subspace, long version) {
        this(context, List.of(), subspace, version);
    }

    public BranchTransaction(Context context, DirectorySubspace subspace) {
        this(context, subspace, LATEST_VERSION);
    }

    /**
     * Creates a transaction that reads the keys missing from its subspace from the ancestors.
     *
     * @param context   context that creates the FoundationDB transaction
     * @param ancestors ancestors of the subspace, from the oldest one to the nearest one
     * @param subspace  subspace that the transaction reads first and writes to
     * @param version   version to read the subspace at, or {@link #LATEST_VERSION}
     */
    public BranchTransaction(Context context, List<Ancestor> ancestors, DirectorySubspace subspace, long version) {
        Transaction tr = context.getTransactionManager().create();
        this(subspace, ancestors, tr, version);
    }

    /**
     * Creates a transaction at the latest version that reads the keys missing from its subspace from the ancestors.
     *
     * @param context   context that creates the FoundationDB transaction
     * @param ancestors ancestors of the subspace, from the oldest one to the nearest one
     * @param subspace  subspace that the transaction reads first and writes to
     */
    public BranchTransaction(Context context, List<Ancestor> ancestors, DirectorySubspace subspace) {
        this(context, ancestors, subspace, LATEST_VERSION);
    }

    // A tombstone hides the key in the ancestors. Without ancestors there is nothing to hide, so none is kept.
    private void addTombstone(byte[] key) {
        if (hasAncestors()) {
            // The DEAD history record cannot be read before the commit, so this transaction reads the tombstone.
            tr.set(packTombstone(key), NULL_BYTES);
        }
    }

    private void removeTombstone(byte[] key) {
        if (hasAncestors()) {
            tr.clear(packTombstone(key));
        }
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
        return new BranchSnapshot(subspace, ancestors, tr.snapshot(), version);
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
        removeTombstone(key);
        writeHistory(key, key.length, HistoryKey.ALIVE, value);
    }

    private void writeClear(byte[] key) {
        addTombstone(key);
        writeHistory(key, key.length, HistoryKey.DEAD, NULL_BYTES);
    }

    @Override
    public void clear(byte[] key) {
        checkWritable();
        tr.clear(packKey(key));
        writeClear(key);
    }

    @Override
    public void clear(byte[] beginKey, byte[] endKey) {
        checkWritable();
        for (KeyValue entry : getRange(beginKey, endKey, ROW_LIMIT_UNLIMITED, true)) {
            writeClear(entry.getKey());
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
            removeTombstone(key);
            writeHistory(key, key.length, HistoryKey.ALIVE | HistoryKey.STAMPED_VALUE, param);
            return;
        }
        // FoundationDB computes the other mutation types after the commit, so the history cannot store their results.
        // A read at a version and a read through an ancestor would not see them.
        throw new UnsupportedOperationException("Unsupported mutation type: '" + optype + "'");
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
        return tr.onError(e).thenApply(retry -> new BranchTransaction(subspace, ancestors, retry, version));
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

    /**
     * Identifies a subspace that a transaction reads below its own.
     *
     * @param subspace subspace of the ancestor
     * @param version  version to read the ancestor at
     */
    public record Ancestor(DirectorySubspace subspace, long version) {
    }

    private static final class BranchSnapshot extends BranchReadTransaction<ReadTransaction> {
        private BranchSnapshot(DirectorySubspace subspace, List<Ancestor> ancestors, ReadTransaction tr, long version) {
            super(subspace, ancestors, tr, version);
        }

        @Override
        public ReadTransaction snapshot() {
            return this;
        }
    }
}
