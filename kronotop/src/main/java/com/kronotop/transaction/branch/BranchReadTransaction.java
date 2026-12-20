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
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.transaction.branch.MergedBranchRange.Entry;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.Function;

abstract class BranchReadTransaction<T extends ReadTransaction> implements ReadTransaction {
    private static final byte LATEST_PREFIX = 0x4C;
    private static final byte HISTORY_PREFIX = 0x58;
    private static final byte TOMBSTONE_PREFIX = 0x54;

    // Like FoundationDB, a key selector resolves to one of these when it moves past the first or the last key.
    private static final byte[] KEYSPACE_BEGIN = new byte[]{};
    private static final byte[] KEYSPACE_END = new byte[]{(byte) 0xFF};

    protected final DirectorySubspace subspace;
    protected final List<BranchTransaction.Ancestor> ancestors;
    protected final byte[] latestPrefix;
    protected final byte[] historyPrefix;
    protected final byte[] tombstonePrefix;
    protected final T tr;
    protected final long version;

    // The layers that are read from the history, from the top one to the oldest ancestor. At the latest version the
    // subspace of the transaction is not one of them, because it is read from its latest keys and its tombstones.
    private final List<Layer> historyLayers;

    // The ancestors are ordered from the oldest one to the nearest one.
    BranchReadTransaction(DirectorySubspace subspace, List<BranchTransaction.Ancestor> ancestors, T tr, long version) {
        this.subspace = subspace;
        this.ancestors = List.copyOf(ancestors);
        this.latestPrefix = prefixOf(subspace, LATEST_PREFIX);
        this.historyPrefix = prefixOf(subspace, HISTORY_PREFIX);
        this.tombstonePrefix = prefixOf(subspace, TOMBSTONE_PREFIX);
        this.tr = tr;
        this.version = version;

        List<Layer> layers = new ArrayList<>();
        if (!isLatestVersion()) {
            layers.add(new Layer(historyPrefix, version));
        }
        for (BranchTransaction.Ancestor ancestor : this.ancestors.reversed()) {
            layers.add(new Layer(prefixOf(ancestor.subspace(), HISTORY_PREFIX), ancestor.version()));
        }
        this.historyLayers = List.copyOf(layers);
    }

    private static byte[] prefixOf(DirectorySubspace subspace, byte prefix) {
        return subspace.pack(Tuple.from(prefix));
    }

    protected boolean isLatestVersion() {
        return version == BranchTransaction.LATEST_VERSION;
    }

    protected boolean hasAncestors() {
        return !ancestors.isEmpty();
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

    protected byte[] packTombstone(byte[] key) {
        return ByteArrayUtil.join(tombstonePrefix, key);
    }

    private static byte[] unpackKey(byte[] prefix, byte[] packedKey) {
        return Arrays.copyOfRange(packedKey, prefix.length, packedKey.length);
    }

    private static KeySelector packSelector(byte[] prefix, KeySelector selector) {
        return new KeySelector(ByteArrayUtil.join(prefix, selector.getKey()), selector.orEqual(), selector.getOffset());
    }

    // FoundationDB can return a boundary outside the latest keys of the branch. Such a boundary becomes the start or
    // the end of the keyspace, so the order of the boundaries stays the same.
    private byte[] unpackBoundary(byte[] boundary) {
        if (ByteArrayUtil.startsWith(boundary, latestPrefix)) {
            return unpackKey(latestPrefix, boundary);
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

        if (isLatestVersion() && !hasAncestors()) {
            return readPrefix(latestPrefix, begin, end, limit, reverse, mode, KeyValue::new);
        }

        List<AsyncIterable<Entry>> sources = new ArrayList<>();
        if (isLatestVersion()) {
            // Every latest key is returned, so the limit of the read is enough for them. A tombstone returns nothing,
            // so the tombstones have no limit. Without a limit, they cannot use a mode that needs one.
            sources.add(readPrefix(latestPrefix, begin, end, limit, reverse, mode,
                    (key, value) -> new Entry(key, value, true)));
            sources.add(readPrefix(tombstonePrefix, begin, end, ROW_LIMIT_UNLIMITED, reverse, StreamingMode.ITERATOR,
                    (key, _) -> new Entry(key, null, false)));
        }
        for (Layer layer : historyLayers) {
            sources.add(new BranchRange(layer.historyPrefix(), historySnapshot(), layer.version(), begin, end, reverse));
        }
        return new MergedBranchRange(sources, limit, reverse, tr.getExecutor());
    }

    // Reads the keys under the prefix and returns them without it.
    private <E> AsyncIterable<E> readPrefix(byte[] prefix, KeySelector begin, KeySelector end, int limit, boolean reverse,
                                            StreamingMode mode, BiFunction<byte[], byte[], E> toEntry) {
        AsyncIterable<KeyValue> entries = tr.getRange(packSelector(prefix, begin), packSelector(prefix, end),
                limit, reverse, mode);
        return AsyncUtil.mapIterable(entries, entry -> toEntry.apply(unpackKey(prefix, entry.getKey()), entry.getValue()));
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
        if (!isLatestVersion()) {
            return getFromHistory(0, key);
        }

        CompletableFuture<byte[]> latest = tr.get(packKey(key));
        if (!hasAncestors()) {
            return latest;
        }
        // Both reads start now, so the tombstone does not cost another round trip.
        CompletableFuture<byte[]> tombstone = tr.get(packTombstone(key));
        return latest.thenCompose(value -> {
            if (value != null) {
                return CompletableFuture.completedFuture(value);
            }
            return tombstone.thenCompose(found -> found == null
                    ? getFromHistory(0, key)
                    : CompletableFuture.completedFuture(null));
        });
    }

    // Reads the key from the history layers, starting from the given one. A layer with no visible entry of the key
    // passes the read to the layer below it.
    private CompletableFuture<byte[]> getFromHistory(int index, byte[] key) {
        if (index == historyLayers.size()) {
            return CompletableFuture.completedFuture(null);
        }

        Layer layer = historyLayers.get(index);
        byte[] begin = ByteArrayUtil.join(layer.historyPrefix(), key);
        byte[] end = HistoryKey.visibleEnd(layer.historyPrefix(), key, layer.version());
        return historySnapshot().getRange(begin, end, 1, true).asList().thenCompose(entries -> {
            if (entries.isEmpty()) {
                return getFromHistory(index + 1, key);
            }
            KeyValue entry = entries.getFirst();
            HistoryKey historyKey = HistoryKey.unpack(layer.historyPrefix(), entry.getKey());
            // The entry can belong to a longer key that starts with the given key. An entry with a versionstamp in its
            // key sorts before the visible end at every version, so its version is checked too.
            if (!Arrays.equals(historyKey.key(), key) || historyKey.version() > layer.version()) {
                return getFromHistory(index + 1, key);
            }
            return CompletableFuture.completedFuture(historyKey.isAlive() ? historyKey.value(entry.getValue()) : null);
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
            AsyncIterable<MappedKeyValue> entries = tr.getMappedRange(packSelector(latestPrefix, from),
                    packSelector(latestPrefix, to), mapper, limit, reverse, mode);
            return AsyncUtil.mapIterable(entries, entry -> new MappedKeyValue(unpackKey(latestPrefix, entry.getKey()),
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

    private record Layer(byte[] historyPrefix, long version) {
    }
}
