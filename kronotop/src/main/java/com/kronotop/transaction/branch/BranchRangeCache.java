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

import com.apple.foundationdb.KeySelector;
import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.ReadTransaction;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;

final class BranchRangeCache {
    private static final long MAX_WEIGHT_BYTES = 256L * 1024 * 1024;

    private static final Cache<BlockKey, List<KeyValue>> blocks = CacheBuilder.newBuilder()
            .maximumWeight(MAX_WEIGHT_BYTES)
            .weigher(BranchRangeCache::weigh)
            .build();

    private BranchRangeCache() {
    }

    // The returned entries are shared between callers and must not be modified.
    static CompletableFuture<List<KeyValue>> getRange(ReadTransaction tr, KeySelector begin, KeySelector end, int limit,
                                                      boolean reverse, long version) {
        BlockKey blockKey = new BlockKey(Bound.of(begin), Bound.of(end), reverse, version);
        List<KeyValue> cached = blocks.getIfPresent(blockKey);
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        return tr.getRange(begin, end, limit, reverse).asList().thenCompose(entries ->
                tr.getReadVersion().thenApply(readVersion -> {
                    // No commit can get a version at or below the read version anymore. Later commits only add entries
                    // with a higher version, which reads at this version skip, so the cached block gives the same
                    // result. A version above the read version can still get new commits.
                    if (version <= readVersion) {
                        blocks.put(blockKey, entries);
                    }
                    return entries;
                }));
    }

    // The bounds are counted too. Otherwise, empty blocks would have no weight and the cache would never evict them.
    private static int weigh(BlockKey blockKey, List<KeyValue> entries) {
        int weight = blockKey.begin().key().remaining() + blockKey.end().key().remaining();
        for (KeyValue entry : entries) {
            weight += entry.getKey().length + entry.getValue().length;
        }
        return weight;
    }

    private record BlockKey(Bound begin, Bound end, boolean reverse, long version) {
    }

    // KeySelector does not define equals and hashCode.
    private record Bound(ByteBuffer key, boolean orEqual, int offset) {
        static Bound of(KeySelector selector) {
            return new Bound(ByteBuffer.wrap(selector.getKey()), selector.orEqual(), selector.getOffset());
        }
    }
}
