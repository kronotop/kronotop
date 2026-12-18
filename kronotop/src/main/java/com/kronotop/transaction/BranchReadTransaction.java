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
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.Function;

abstract class BranchReadTransaction<T extends ReadTransaction> implements ReadTransaction {
    private static final byte LATEST_PREFIX = 0x4C;
    private static final byte HISTORY_PREFIX = 0x58;

    // Like FoundationDB, a key selector resolves to one of these when it moves past the first or the last key.
    private static final byte[] KEYSPACE_BEGIN = new byte[]{};
    private static final byte[] KEYSPACE_END = new byte[]{(byte) 0xFF};

    protected final DirectorySubspace subspace;
    protected final byte[] latestPrefix;
    protected final byte[] historyPrefix;
    protected final T tr;
    protected final long version;

    BranchReadTransaction(DirectorySubspace subspace, T tr, long version) {
        this.subspace = subspace;
        this.latestPrefix = subspace.pack(Tuple.from(LATEST_PREFIX));
        this.historyPrefix = subspace.pack(Tuple.from(HISTORY_PREFIX));
        this.tr = tr;
        this.version = version;
    }

    protected boolean isLatestVersion() {
        return version == BranchTransaction.LATEST_VERSION;
    }

    protected void checkSupportedAtVersion() {
        if (!isLatestVersion()) {
            throw new UnsupportedOperationException("Not supported in a transaction opened at version '" + version + "'");
        }
    }

    // The key is not escaped, because FoundationDB writes a versionstamp into it as raw bytes.
    protected byte[] packKey(byte[] key) {
        return ByteArrayUtil.join(latestPrefix, key);
    }

    private byte[] unpackKey(byte[] packedKey) {
        return Arrays.copyOfRange(packedKey, latestPrefix.length, packedKey.length);
    }

    private KeySelector packSelector(KeySelector selector) {
        return new KeySelector(packKey(selector.getKey()), selector.orEqual(), selector.getOffset());
    }

    // FoundationDB can return a boundary outside the latest keys of the branch. Such a boundary becomes the start or
    // the end of the keyspace, so the order of the boundaries stays the same.
    private byte[] unpackBoundary(byte[] boundary) {
        if (ByteArrayUtil.startsWith(boundary, latestPrefix)) {
            return unpackKey(boundary);
        }
        return ByteArrayUtil.compareUnsigned(boundary, latestPrefix) < 0 ? KEYSPACE_BEGIN : KEYSPACE_END;
    }

    // Calls the read function with selectors that have offset 1. Other selectors are first resolved to a key.
    private <E> AsyncIterable<E> readBetween(KeySelector begin, KeySelector end,
                                             BiFunction<KeySelector, KeySelector, AsyncIterable<E>> read) {
        if (begin.getOffset() == 1 && end.getOffset() == 1) {
            return read.apply(begin, end);
        }
        return new DeferredRange<>(getKey(begin).thenCombine(getKey(end), (beginKey, endKey) ->
                read.apply(KeySelector.firstGreaterOrEqual(beginKey), KeySelector.firstGreaterOrEqual(endKey))));
    }

    // History entries at or below the version never change, so a read conflict range on them has nothing to detect.
    private ReadTransaction historySnapshot() {
        return tr.snapshot();
    }

    // The offset of both selectors must be 1.
    private AsyncIterable<KeyValue> readRange(KeySelector begin, KeySelector end, int limit, boolean reverse, StreamingMode mode) {
        if (limit < 0) {
            throw new IllegalArgumentException("Limit cannot be negative");
        }

        if (isLatestVersion()) {
            AsyncIterable<KeyValue> entries = tr.getRange(packSelector(begin), packSelector(end), limit, reverse, mode);
            return AsyncUtil.mapIterable(entries,
                    entry -> new KeyValue(unpackKey(entry.getKey()), entry.getValue())
            );
        }
        return new BranchRange(historyPrefix, historySnapshot(), version, begin, end, limit, reverse);
    }

    @Override
    public boolean isSnapshot() {
        return !isLatestVersion() || tr.isSnapshot();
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
        return isLatestVersion() && tr.addReadConflictRangeIfNotSnapshot(packKey(keyBegin), packKey(keyEnd));
    }

    @Override
    public boolean addReadConflictKeyIfNotSnapshot(byte[] key) {
        return isLatestVersion() && tr.addReadConflictKeyIfNotSnapshot(packKey(key));
    }

    @Override
    public CompletableFuture<byte[]> get(byte[] key) {
        if (isLatestVersion()) {
            return tr.get(packKey(key));
        }

        byte[] begin = ByteArrayUtil.join(historyPrefix, key);
        byte[] end = HistoryKey.visibleEnd(historyPrefix, key, version);
        return historySnapshot().getRange(begin, end, 1, true).asList().thenApply(entries -> {
            if (entries.isEmpty()) {
                return null;
            }
            KeyValue entry = entries.getFirst();
            HistoryKey historyKey = HistoryKey.unpack(historyPrefix, entry.getKey());
            // The entry can belong to a longer key that starts with the given key. An entry with a versionstamp in its
            // key sorts before the visible end at every version, so its version is checked too.
            if (!historyKey.isAlive() || !Arrays.equals(historyKey.key(), key) || historyKey.version() > version) {
                return null;
            }
            return historyKey.value(entry.getValue());
        });
    }

    @Override
    public CompletableFuture<byte[]> getKey(KeySelector selector) {
        // History keeps many entries per key, so the offset has to count the visible keys.
        int offset = selector.getOffset();
        KeySelector bound = new KeySelector(selector.getKey(), selector.orEqual(), 1);
        if (offset >= 1) {
            KeySelector end = KeySelector.firstGreaterOrEqual(KEYSPACE_END);
            return lastKeyOf(getRange(bound, end, offset, false), offset, KEYSPACE_END);
        }
        int count = 1 - offset;
        KeySelector begin = KeySelector.firstGreaterOrEqual(KEYSPACE_BEGIN);
        return lastKeyOf(getRange(begin, bound, count, true), count, KEYSPACE_BEGIN);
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
        return readBetween(begin, end, (from, to) -> readRange(from, to, limit, reverse, mode));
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
        return readRange(KeySelector.firstGreaterOrEqual(begin), KeySelector.firstGreaterOrEqual(end), limit, reverse, mode);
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
        return readBetween(begin, end, (from, to) -> {
            AsyncIterable<MappedKeyValue> entries = tr.getMappedRange(packSelector(from), packSelector(to),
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
