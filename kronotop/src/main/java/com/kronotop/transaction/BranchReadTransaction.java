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

package com.kronotop.transaction;

import com.apple.foundationdb.*;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;

import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.Function;

abstract class BranchReadTransaction<T extends ReadTransaction> implements ReadTransaction {
    static final long ALIVE = 1;
    private static final byte HISTORY_PREFIX = 0x58;

    // The first byte of every byte[] in a packed tuple.
    private static final byte[] BYTES_TYPE_CODE = new byte[]{0x01};

    // Like FoundationDB, a key selector resolves to one of these when it moves past the first or the last key.
    private static final byte[] KEYSPACE_BEGIN = new byte[]{};
    private static final byte[] KEYSPACE_END = new byte[]{(byte) 0xFF};

    protected final DirectorySubspace subspace;
    protected final Subspace history;
    protected final T tr;
    protected final long version;

    BranchReadTransaction(DirectorySubspace subspace, T tr, long version) {
        this.subspace = subspace;
        this.history = subspace.subspace(Tuple.from(HISTORY_PREFIX));
        this.tr = tr;
        this.version = version;
    }

    static boolean isAlive(Tuple mvccKey) {
        return (mvccKey.getLong(2) & 1) == ALIVE;
    }

    // Entries of the key with a version up to the given one sort before this bound. Newer entries sort after it.
    static byte[] visibleEnd(Subspace history, byte[] key, long version) {
        return history.range(Tuple.from(key, version)).end;
    }

    // Returns the key where a range starts or ends for a selector with offset 1.
    private static byte[] boundOf(KeySelector selector) {
        byte[] key = selector.getKey();
        return selector.orEqual() ? ByteArrayUtil.join(key, new byte[]{0x00}) : key;
    }

    protected boolean isLatestVersion() {
        return version == BranchTransaction.LATEST_VERSION;
    }

    protected void checkSupportedAtVersion() {
        if (!isLatestVersion()) {
            throw new UnsupportedOperationException("Not supported in a transaction opened at version '" + version + "'");
        }
    }

    protected byte[] packKey(byte[] key) {
        return subspace.pack(key);
    }

    private byte[] unpackKey(byte[] packedKey) {
        return subspace.unpack(packedKey).getBytes(0);
    }

    // FoundationDB can return a boundary that is outside the latest keys of the branch or is only a part of a packed
    // key. The result keeps the order of the boundaries in both cases.
    private byte[] unpackBoundary(byte[] boundary) {
        byte[] latestKeys = ByteArrayUtil.join(subspace.getKey(), BYTES_TYPE_CODE);
        if (!ByteArrayUtil.startsWith(boundary, latestKeys)) {
            return ByteArrayUtil.compareUnsigned(boundary, latestKeys) < 0 ? KEYSPACE_BEGIN : KEYSPACE_END;
        }

        ByteArrayOutputStream key = new ByteArrayOutputStream(boundary.length - latestKeys.length);
        for (int i = latestKeys.length; i < boundary.length; i++) {
            byte current = boundary[i];
            if (current == 0x00) {
                // A packed key stores 0x00 as 0x00 0xFF. A single 0x00 ends the key.
                if (i + 1 == boundary.length || boundary[i + 1] != (byte) 0xFF) {
                    break;
                }
                i++;
            }
            key.write(current);
        }
        return key.toByteArray();
    }

    private <E> AsyncIterable<E> readBetween(KeySelector begin, KeySelector end,
                                             BiFunction<byte[], byte[], AsyncIterable<E>> read) {
        if (begin.getOffset() == 1 && end.getOffset() == 1) {
            return read.apply(boundOf(begin), boundOf(end));
        }
        return new DeferredRange<>(getKey(begin).thenCombine(getKey(end), read));
    }

    @Override
    public boolean isSnapshot() {
        return tr.isSnapshot();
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
        int offset = selector.getOffset();
        if (isLatestVersion()) {
            return tr.getKey(new KeySelector(packKey(selector.getKey()), selector.orEqual(), offset))
                    .thenApply(this::unpackBoundary);
        }

        // History keeps many entries per key, so the offset has to count the visible keys.
        byte[] bound = boundOf(selector);
        if (offset >= 1) {
            return lastKeyOf(getRange(bound, KEYSPACE_END, offset, false), offset, KEYSPACE_END);
        }
        int count = 1 - offset;
        return lastKeyOf(getRange(KEYSPACE_BEGIN, bound, count, true), count, KEYSPACE_BEGIN);
    }

    private CompletableFuture<byte[]> lastKeyOf(AsyncIterable<KeyValue> range, int count, byte[] defaultKey) {
        return range.asList().thenApply(entries -> entries.size() < count ? defaultKey : entries.getLast().getKey());
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end) {
        return getRange(begin, end, ROW_LIMIT_UNLIMITED);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit) {
        return getRange(begin, end, limit, false);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit, boolean reverse) {
        return getRange(begin, end, limit, reverse, StreamingMode.ITERATOR);
    }

    @Override
    public AsyncIterable<KeyValue> getRange(KeySelector begin, KeySelector end, int limit, boolean reverse, StreamingMode mode) {
        return readBetween(begin, end, (beginKey, endKey) -> getRange(beginKey, endKey, limit, reverse, mode));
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

    // The mapper works on the packed keys, and the mapped entries are returned as FoundationDB stores them.
    @Override
    public AsyncIterable<MappedKeyValue> getMappedRange(KeySelector begin, KeySelector end, byte[] mapper, int limit, boolean reverse, StreamingMode mode) {
        // A past read has no meaningful result. FoundationDB would return all versions of the keys.
        checkSupportedAtVersion();
        return readBetween(begin, end, (beginKey, endKey) -> {
            AsyncIterable<MappedKeyValue> entries = tr.getMappedRange(
                    KeySelector.firstGreaterOrEqual(packKey(beginKey)),
                    KeySelector.firstGreaterOrEqual(packKey(endKey)),
                    mapper, limit, reverse, mode);
            return AsyncUtil.mapIterable(entries, entry -> new MappedKeyValue(unpackKey(entry.getKey()),
                    entry.getValue(), entry.getRangeBegin(), entry.getRangeEnd(), entry.getRangeResult()));
        });
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(byte[] begin, byte[] end) {
        // A past read has no meaningful result. The size would include all versions of the keys.
        checkSupportedAtVersion();
        return tr.getEstimatedRangeSizeBytes(packKey(begin), packKey(end));
    }

    @Override
    public CompletableFuture<Long> getEstimatedRangeSizeBytes(Range range) {
        return getEstimatedRangeSizeBytes(range.begin, range.end);
    }

    @Override
    public CompletableFuture<KeyArrayResult> getRangeSplitPoints(byte[] begin, byte[] end, long chunkSize) {
        // A past read has no meaningful result. The chunk sizes would include all versions of the keys.
        checkSupportedAtVersion();
        return tr.getRangeSplitPoints(packKey(begin), packKey(end), chunkSize).thenApply(result -> {
            List<byte[]> keys = result.getKeys().stream().map(this::unpackBoundary).toList();
            int[] lengths = keys.stream().mapToInt(key -> key.length).toArray();
            return new KeyArrayResult(ByteArrayUtil.join(keys.toArray(byte[][]::new)), lengths);
        });
    }

    @Override
    public CompletableFuture<KeyArrayResult> getRangeSplitPoints(Range range, long chunkSize) {
        return getRangeSplitPoints(range.begin, range.end, chunkSize);
    }

    @Override
    public CompletableFuture<KeyRangeArrayResult> getBlobGranuleRanges(byte[] begin, byte[] end, int rowLimit) {
        // A past read has no meaningful result. Blob granules do not depend on the version.
        checkSupportedAtVersion();
        return tr.getBlobGranuleRanges(packKey(begin), packKey(end), rowLimit).thenApply(result ->
                new KeyRangeArrayResult(result.getKeyRanges().stream()
                        .map(range -> new Range(unpackBoundary(range.begin), unpackBoundary(range.end)))
                        .toArray(Range[]::new)));
    }

    @Override
    public TransactionOptions options() {
        return tr.options();
    }

    @Override
    public <R> R read(Function<? super ReadTransaction, R> retryable) {
        return retryable.apply(this);
    }

    @Override
    public <R> CompletableFuture<R> readAsync(Function<? super ReadTransaction, ? extends CompletableFuture<R>> retryable) {
        return retryable.apply(this);
    }

    @Override
    public Executor getExecutor() {
        return tr.getExecutor();
    }
}
