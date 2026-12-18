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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncIterator;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BranchTransactionBenchmark extends BaseStandaloneInstanceTest {
    private static final int KEYS = 120_000;
    private static final int KEYS_PER_TRANSACTION = 2_000;
    private static final int KEYS_TO_READ = 10_000;
    private static final int WARMUP_ROUNDS = 50;
    private static final int ROUNDS = 200;
    private static final byte[] VALUE = new byte[32];

    private DirectorySubspace plain;
    private DirectorySubspace branch;

    private static byte[] key(int i) {
        return String.format("key-%08d", i).getBytes(StandardCharsets.UTF_8);
    }

    private byte[] plainKey(int i) {
        return plain.pack(Tuple.from((Object) key(i)));
    }

    @Test
    void shouldCompareGetRangeLatencyWithHeavyGarbage() throws InterruptedException {
        // Behavior: A plain subspace and a branch hold the same 100,000 live keys. The history of the branch has
        // three entries for each live key and 20,000 cleared keys between them. The benchmark reads the first 10,000
        // live keys with a plain read, a latest read, a history read with a cold cache and a history read with a hot
        // cache, and prints the latencies.
        compareGetRange("heavy garbage", i -> i % 6 == 5 ? 0 : 3);
    }

    @Test
    void shouldCompareGetRangeLatencyWithModerateGarbage() throws InterruptedException {
        // Behavior: A plain subspace and a branch hold the same 114,000 live keys. In the history of the branch,
        // 24,000 of them have two entries, the rest have one, and there are 6,000 cleared keys between them. The
        // benchmark reads the first 10,000 live keys with a plain read, a latest read, a history read with a cold
        // cache and a history read with a hot cache, and prints the latencies.
        compareGetRange("moderate garbage", i -> i % 20 == 19 ? 0 : i % 5 == 0 ? 2 : 1);
    }

    // versions returns the number of versions of a live key, or 0 for a cleared key.
    private void compareGetRange(String scenario, IntUnaryOperator versions) throws InterruptedException {
        plain = createOrOpenSubspaceUnderCluster("benchmark-plain");
        branch = createOrOpenSubspaceUnderCluster("benchmark-branch");
        writeKeys(versions);

        // All keys are committed at or before this read version, so reads at it see every key and the cache keeps their
        // blocks.
        long hotVersion;
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            hotVersion = tr.getReadVersion().join();
        }

        long[] plainLatencies = new long[ROUNDS];
        long[] latestLatencies = new long[ROUNDS];
        long[] coldLatencies = new long[ROUNDS];
        long[] hotLatencies = new long[ROUNDS];
        for (int i = -WARMUP_ROUNDS; i < ROUNDS; i++) {
            // Blocks are cached per version, so a new commit version in each round always misses the cache.
            long coldVersion = commitMarker();
            long plainLatency = measure(tr -> tr.getRange(plainKey(0), plainKey(KEYS)));
            long latestLatency = measure(tr -> branchRange(tr, BranchTransaction.LATEST_VERSION));
            long coldLatency = measure(tr -> branchRange(tr, coldVersion));
            long hotLatency = measure(tr -> branchRange(tr, hotVersion));
            if (i >= 0) {
                plainLatencies[i] = plainLatency;
                latestLatencies[i] = latestLatency;
                coldLatencies[i] = coldLatency;
                hotLatencies[i] = hotLatency;
            }
        }

        System.out.printf("Scenario: %s%n", scenario);
        print("plain", plainLatencies);
        print("latest", latestLatencies);
        print("history cold", coldLatencies);
        print("history hot", hotLatencies);
    }

    // Commits a write outside the ranges that the benchmark reads, and returns its commit version.
    private long commitMarker() {
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            tr.set(plain.pack(Tuple.from("marker")), VALUE);
            tr.commit().join();
            return tr.getCommittedVersion();
        }
    }

    private AsyncIterable<KeyValue> branchRange(Transaction tr, long version) {
        return new BranchTransaction(branch, tr, version).getRange(key(0), key(KEYS));
    }

    private void writeKeys(IntUnaryOperator versions) {
        for (int begin = 0; begin < KEYS; begin += KEYS_PER_TRANSACTION) {
            try (Transaction tr = context.getFoundationDB().createTransaction()) {
                Transaction branchTr = new BranchTransaction(branch, tr, BranchTransaction.LATEST_VERSION);
                for (int i = begin; i < begin + KEYS_PER_TRANSACTION; i++) {
                    int versionCount = versions.applyAsInt(i);
                    if (versionCount == 0) {
                        branchTr.set(key(i), VALUE);
                        branchTr.clear(key(i));
                        continue;
                    }
                    tr.set(plainKey(i), VALUE);
                    for (int version = 0; version < versionCount; version++) {
                        branchTr.set(key(i), VALUE);
                    }
                }
                tr.commit().join();
            }
        }
    }

    private long measure(Function<Transaction, AsyncIterable<KeyValue>> getRange) {
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            tr.getReadVersion().join();

            long start = System.nanoTime();
            AsyncIterator<KeyValue> iterator = getRange.apply(tr).iterator();
            int count = 0;
            while (count < KEYS_TO_READ && iterator.hasNext()) {
                iterator.next();
                count++;
            }
            long latency = System.nanoTime() - start;

            iterator.cancel();
            assertEquals(KEYS_TO_READ, count);
            return latency;
        }
    }

    private void print(String name, long[] latencies) {
        Arrays.sort(latencies);
        System.out.printf("%-12s p50=%.2f ms p99=%.2f ms%n", name,
                latencies[ROUNDS / 2] / 1e6, latencies[ROUNDS * 99 / 100] / 1e6);
    }
}
