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
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BranchRangeCacheTest extends BaseStandaloneInstanceTest {
    private static final byte[] VALUE = new byte[]{1};

    private DirectorySubspace subspace;

    @BeforeEach
    void setUpRange() {
        subspace = createOrOpenSubspaceUnderCluster("branch-range-cache-test");
    }

    private void set(Transaction tr, String key) {
        tr.set(subspace.pack(Tuple.from(key)), VALUE);
    }

    // Commits a write outside the range that the tests read, and returns its commit version.
    private long commitOutsideRange() {
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            set(tr, "z");
            tr.commit().join();
            return tr.getCommittedVersion();
        }
    }

    private List<String> readKeys(Transaction tr, boolean reverse, long version) {
        KeySelector begin = KeySelector.firstGreaterOrEqual(subspace.pack(Tuple.from("a")));
        KeySelector end = KeySelector.firstGreaterOrEqual(subspace.pack(Tuple.from("z")));
        return BranchRangeCache.getRange(tr, begin, end, BranchRange.BLOCK_SIZE, reverse, version).join().stream()
                .map(entry -> subspace.unpack(entry.getKey()).getString(0))
                .toList();
    }

    @Test
    void shouldReturnCachedBlockForOldVersion() {
        // Behavior: A range that holds key a is read at the read version of the transaction, then key b is written to
        // the range. The same read at the same version comes from the cache and returns only a.
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            long version = tr.getReadVersion().join();
            set(tr, "a");
            assertEquals(List.of("a"), readKeys(tr, false, version));

            set(tr, "b");
            assertEquals(List.of("a"), readKeys(tr, false, version));
        }
    }

    @Test
    void shouldNotCacheBlockForRecentVersion() {
        // Behavior: A transaction takes its read version, then another transaction commits. The first transaction
        // reads a range that holds key a at that commit version, which is after its read version, and then writes key
        // b to the range. The same read at the same version goes to FoundationDB and returns a and b.
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            tr.getReadVersion().join();
            long recentVersion = commitOutsideRange();
            set(tr, "a");
            assertEquals(List.of("a"), readKeys(tr, false, recentVersion));

            set(tr, "b");
            assertEquals(List.of("a", "b"), readKeys(tr, false, recentVersion));
        }
    }

    @Test
    void shouldNotShareBlockBetweenVersions() {
        // Behavior: Two transactions commit one after the other. A range that holds key a is read at the second commit
        // version, then key b is written to the range. Reading the range at the first commit version does not use the
        // cached block and returns a and b.
        long olderVersion = commitOutsideRange();
        long version = commitOutsideRange();
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            set(tr, "a");
            assertEquals(List.of("a"), readKeys(tr, false, version));

            set(tr, "b");
            assertEquals(List.of("a", "b"), readKeys(tr, false, olderVersion));
        }
    }

    @Test
    void shouldNotShareBlockBetweenDirections() {
        // Behavior: A range that holds keys a and b is read at the read version of the transaction, first forward and
        // then in reverse. The forward read returns a, b and the reverse read returns b, a.
        try (Transaction tr = context.getFoundationDB().createTransaction()) {
            long version = tr.getReadVersion().join();
            set(tr, "a");
            set(tr, "b");

            assertEquals(List.of("a", "b"), readKeys(tr, false, version));
            assertEquals(List.of("b", "a"), readKeys(tr, true, version));
        }
    }
}
