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

import com.apple.foundationdb.Range;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BranchTransactionTest extends BaseStandaloneInstanceTest {
    private static final byte[] KEY = bytes("key");

    private DirectorySubspace subspace;

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @BeforeEach
    void openSubspace() {
        subspace = createOrOpenSubspaceUnderCluster("branch-transaction-test");
    }

    @Test
    void shouldGetValueAfterSet() {
        // Behavior: A key is set and then read in the same transaction. The read returns the value before commit.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("value"));

            assertArrayEquals(bytes("value"), tr.get(KEY).join());
        }
    }

    @Test
    void shouldGetLatestValueWhenKeyIsSetTwice() {
        // Behavior: The same key is set twice in one transaction. The read returns the second value.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("first"));
            tr.set(KEY, bytes("second"));

            assertArrayEquals(bytes("second"), tr.get(KEY).join());
        }
    }

    @Test
    void shouldReturnNullWhenKeyDoesNotExist() {
        // Behavior: Reading a key that was never set returns null.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertNull(tr.get(bytes("missing-key")).join());
        }
    }

    @Test
    void shouldReturnNullAfterClear() {
        // Behavior: A key is set and then cleared in the same transaction. The read returns null.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("value"));
            tr.clear(KEY);

            assertNull(tr.get(KEY).join());
        }
    }

    @Test
    void shouldGetNewValueWhenClearedKeyIsSetAgain() {
        // Behavior: A key is set, cleared and set again in the same transaction. The read returns the last value.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("old"));
            tr.clear(KEY);
            tr.set(KEY, bytes("new"));

            assertArrayEquals(bytes("new"), tr.get(KEY).join());
        }
    }

    @Test
    void shouldSeeCommittedSetAndClearFromLaterTransactions() {
        // Behavior: One transaction sets a key and commits. A second transaction reads the value, clears the key
        // and commits. A third transaction reads the key and gets null.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("value"));
            tr.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertArrayEquals(bytes("value"), tr.get(KEY).join());
            tr.clear(KEY);
            tr.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertNull(tr.get(KEY).join());
        }
    }

    @Test
    void shouldClearKeysInRange() {
        // Behavior: Keys a, b and c are set, then the range from a to c is cleared in the same transaction.
        // Reading a and b returns null. c keeps its value because the end of the range is exclusive.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.set(bytes("c"), bytes("value-c"));
            tr.clear(bytes("a"), bytes("c"));

            assertNull(tr.get(bytes("a")).join());
            assertNull(tr.get(bytes("b")).join());
            assertArrayEquals(bytes("value-c"), tr.get(bytes("c")).join());
        }
    }

    @Test
    void shouldClearKeysInRangeObject() {
        // Behavior: Keys a and b are set, then a Range object from a to b is cleared in the same transaction.
        // Reading a returns null. b keeps its value because the end of the range is exclusive.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.clear(new Range(bytes("a"), bytes("b")));

            assertNull(tr.get(bytes("a")).join());
            assertArrayEquals(bytes("value-b"), tr.get(bytes("b")).join());
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    void shouldClearKeysWithPrefix() {
        // Behavior: Two keys start with "user:" and one key starts with "order:". Clearing the "user:" prefix
        // makes both user keys return null. The order key keeps its value.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("user:1"), bytes("first"));
            tr.set(bytes("user:2"), bytes("second"));
            tr.set(bytes("order:1"), bytes("order"));
            tr.clearRangeStartsWith(bytes("user:"));

            assertNull(tr.get(bytes("user:1")).join());
            assertNull(tr.get(bytes("user:2")).join());
            assertArrayEquals(bytes("order"), tr.get(bytes("order:1")).join());
        }
    }

    @Test
    void shouldClearCommittedKeysInRange() {
        // Behavior: One transaction sets a and b and commits. A second transaction clears the range that holds
        // both keys and commits. A third transaction reads the keys and gets null for both.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.clear(bytes("a"), bytes("c"));
            tr.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertNull(tr.get(bytes("a")).join());
            assertNull(tr.get(bytes("b")).join());
        }
    }

    @Test
    void shouldRejectNullRangeBounds() {
        // Behavior: Clearing a range with a null begin or end key throws IllegalArgumentException.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertThrows(IllegalArgumentException.class, () -> tr.clear(null, bytes("b")));
            assertThrows(IllegalArgumentException.class, () -> tr.clear(bytes("a"), null));
        }
    }
}
