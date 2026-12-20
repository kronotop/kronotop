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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncIterator;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfSystemProperty(named = "benchmark", matches = "true")
class BranchTransactionBenchmark extends BaseStandaloneInstanceTest {
    private static final int KEYS = 120_000;
    private static final int KEYS_PER_TRANSACTION = 2_000;
    private static final int KEYS_TO_READ = 10_000;
    private static final int WARMUP_ROUNDS = 50;
    private static final int ROUNDS = 2_000;
    private static final byte[] VALUE = new byte[32];

    private DirectorySubspace plain;
    private DirectorySubspace branch;
    private DirectorySubspace parent;

    @BeforeEach
    void openSubspaces() {
        plain = createOrOpenSubspaceUnderCluster("benchmark-plain");
        branch = createOrOpenSubspaceUnderCluster("benchmark-branch");
        parent = createOrOpenSubspaceUnderCluster("benchmark-parent");
    }

    private static byte[] key(int i) {
        return String.format("key-%08d", i).getBytes(StandardCharsets.UTF_8);
    }

    private byte[] plainKey(int i) {
        return plain.pack(Tuple.from((Object) key(i)));
    }

    @Test
    void shouldCompareGetRangeLatencyWithHeavyGarbage() {
        // Behavior: A plain subspace and a branch hold the same 100,000 live keys. The history of the branch has
        // three entries for each live key and 20,000 cleared keys between them. The benchmark reads the first 10,000
        // live keys with a plain read, a latest read, a history read with a cold cache and a history read with a hot
        // cache, and prints the latencies.
        compareGetRange("heavy garbage", i -> i % 6 == 5 ? 0 : 3);
    }

    @Test
    void shouldCompareGetRangeLatencyWithModerateGarbage() {
        // Behavior: A plain subspace and a branch hold the same 114,000 live keys. In the history of the branch,
        // 24,000 of them have two entries, the rest have one, and there are 6,000 cleared keys between them. The
        // benchmark reads the first 10,000 live keys with a plain read, a latest read, a history read with a cold
        // cache and a history read with a hot cache, and prints the latencies.
        compareGetRange("moderate garbage", i -> i % 20 == 19 ? 0 : i % 5 == 0 ? 2 : 1);
    }

    @Test
    void shouldCompareGetRangeLatencyWithAncestor() {
        // Behavior: An ancestor holds 120,000 keys. A branch opened with that ancestor sets 12,000 of them again and
        // clears another 12,000. A plain subspace holds the 108,000 keys that the branch still sees. The benchmark
        // reads the first 10,000 of them with a plain read, a read through the ancestor with a cold cache and a read
        // through the ancestor with a hot cache, and prints the latencies.
        writeKeys(tr -> new BranchTransaction(parent, tr, BranchTransaction.LATEST_VERSION),
                (_, parentTr, i) -> parentTr.set(key(i), VALUE));
        long hotVersion = currentVersion();
        writeKeys(tr -> ancestorTransaction(tr, hotVersion), (tr, branchTr, i) -> {
            if (i % 10 == 5) {
                branchTr.clear(key(i));
                return;
            }
            tr.set(plainKey(i), VALUE);
            if (i % 10 == 0) {
                branchTr.set(key(i), VALUE);
            }
        });

        compare("ancestor", coldVersion -> List.of(
                plainRead(),
                new Read("ancestor cold", tr -> ancestorTransaction(tr, coldVersion).getRange(key(0), key(KEYS))),
                new Read("ancestor hot", tr -> ancestorTransaction(tr, hotVersion).getRange(key(0), key(KEYS)))));
    }

    // versions returns the number of versions of a live key, or 0 for a cleared key.
    private void compareGetRange(String scenario, IntUnaryOperator versions) {
        writeKeys(tr -> new BranchTransaction(branch, tr, BranchTransaction.LATEST_VERSION), (tr, branchTr, i) -> {
            int versionCount = versions.applyAsInt(i);
            if (versionCount == 0) {
                branchTr.set(key(i), VALUE);
                branchTr.clear(key(i));
                return;
            }
            tr.set(plainKey(i), VALUE);
            for (int version = 0; version < versionCount; version++) {
                branchTr.set(key(i), VALUE);
            }
        });
        long hotVersion = currentVersion();

        compare(scenario, coldVersion -> List.of(
                plainRead(),
                new Read("latest", tr -> branchRange(tr, BranchTransaction.LATEST_VERSION)),
                new Read("history cold", tr -> branchRange(tr, coldVersion)),
                new Read("history hot", tr -> branchRange(tr, hotVersion))));
    }

    // Returns a read version. All keys are committed at or before it, so reads at it see every key and the cache keeps
    // their blocks.
    private long currentVersion() {
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            return tr.getReadVersion().join();
        }
    }

    // Measures the reads in every round and prints their latencies. readsOf returns the reads of one round for the
    // cold version of that round. The order of the reads shifts by one in each round, so every read runs first
    // equally often.
    private void compare(String scenario, LongFunction<List<Read>> readsOf) {
        Map<String, long[]> latencies = new LinkedHashMap<>();
        for (int round = -WARMUP_ROUNDS; round < ROUNDS; round++) {
            // Blocks are cached per version, so a new commit version in each round always misses the cache.
            List<Read> reads = readsOf.apply(commitMarker());
            for (int i = 0; i < reads.size(); i++) {
                Read read = reads.get(Math.floorMod(round + i, reads.size()));
                long latency = measure(read.getRange());
                if (round >= 0) {
                    latencies.computeIfAbsent(read.name(), _ -> new long[ROUNDS])[round] = latency;
                }
            }
        }

        System.out.printf("Scenario: %s%n", scenario);
        latencies.forEach(this::print);
    }

    private Read plainRead() {
        return new Read("plain", tr -> tr.getRange(plainKey(0), plainKey(KEYS)));
    }

    // Opens the branch at the latest version with the parent as its ancestor.
    private Transaction ancestorTransaction(Transaction tr, long parentVersion) {
        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, parentVersion));
        return new BranchTransaction(branch, ancestors, tr, BranchTransaction.LATEST_VERSION);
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

    // Runs the writer for every key, in transactions of a fixed number of keys. open returns the branch transaction
    // that the writer gets next to the FoundationDB transaction.
    private void writeKeys(Function<Transaction, Transaction> open, KeyWriter writer) {
        for (int begin = 0; begin < KEYS; begin += KEYS_PER_TRANSACTION) {
            try (Transaction tr = context.getFoundationDB().createTransaction()) {
                Transaction branchTr = open.apply(tr);
                for (int i = begin; i < begin + KEYS_PER_TRANSACTION; i++) {
                    writer.write(tr, branchTr, i);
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
        System.out.printf("%-13s min=%.2f ms p50=%.2f ms p99=%.2f ms%n", name,
                latencies[0] / 1e6, latencies[ROUNDS / 2] / 1e6, latencies[ROUNDS * 99 / 100] / 1e6);
    }

    private record Read(String name, Function<Transaction, AsyncIterable<KeyValue>> getRange) {
    }

    private interface KeyWriter {
        void write(Transaction tr, Transaction branchTr, int i);
    }
}
