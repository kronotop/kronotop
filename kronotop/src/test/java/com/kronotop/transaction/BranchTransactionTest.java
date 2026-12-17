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
import com.apple.foundationdb.Range;
import com.apple.foundationdb.ReadTransaction;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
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

    private static void assertEntries(List<KeyValue> entries, String... expected) {
        List<String> actual = entries.stream()
                .map(entry -> new String(entry.getKey(), StandardCharsets.UTF_8) + "="
                        + new String(entry.getValue(), StandardCharsets.UTF_8))
                .toList();
        assertEquals(List.of(expected), actual);
    }

    @Test
    void shouldGetLatestValuesInRange() {
        // Behavior: Keys a, b and c are set, and a is set twice. Reading the range from a to c returns a with its
        // second value, then b. c is left out because the end of the range is exclusive.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("first"));
            tr.set(bytes("a"), bytes("second"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.set(bytes("c"), bytes("value-c"));

            assertEntries(tr.getRange(bytes("a"), bytes("c")).asList().join(), "a=second", "b=value-b");
        }
    }

    @Test
    void shouldSkipClearedKeysInRange() {
        // Behavior: Keys a, b and c are set, then b is cleared. Reading the range returns only a and c.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.set(bytes("c"), bytes("value-c"));
            tr.clear(bytes("b"));

            assertEntries(tr.getRange(bytes("a"), bytes("d")).asList().join(), "a=value-a", "c=value-c");
        }
    }

    @Test
    void shouldReturnEmptyRangeWhenAllKeysAreCleared() {
        // Behavior: Keys a and b are set and then cleared. Reading the range returns nothing.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.clear(bytes("a"));
            tr.clear(bytes("b"));

            assertEntries(tr.getRange(bytes("a"), bytes("c")).asList().join());
        }
    }

    @Test
    void shouldGetRangeWhenKeyHasMoreVersionsThanBlock() {
        // Behavior: Key b is set more times than one block can hold, and a and c are set once. Reading the range
        // returns a, b and c once each, and b has its last value.
        int versions = BranchRange.BLOCK_SIZE * 2;
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            for (int i = 1; i <= versions; i++) {
                tr.set(bytes("b"), bytes("value-" + i));
            }
            tr.set(bytes("c"), bytes("value-c"));

            assertEntries(tr.getRange(bytes("a"), bytes("d")).asList().join(),
                    "a=value-a", "b=value-" + versions, "c=value-c");
        }
    }

    @Test
    void shouldGetKeyAfterClearedKeysLongerThanBlock() {
        // Behavior: More cleared keys than one block can hold come before a key that still has a value. Reading the
        // range returns only that key.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            for (int i = 0; i <= BranchRange.BLOCK_SIZE; i++) {
                tr.clear(bytes(String.format("a%05d", i)));
            }
            tr.set(bytes("b"), bytes("value-b"));

            assertEntries(tr.getRange(bytes("a"), bytes("c")).asList().join(), "b=value-b");
        }
    }

    @Test
    void shouldGetRangeInReverse() {
        // Behavior: Keys a, b, c and d are set, a is set twice and b is cleared. Reading the range from a to d in
        // reverse returns c, then a with its second value. d is left out because the end of the range is exclusive.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("first"));
            tr.set(bytes("a"), bytes("second"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.set(bytes("c"), bytes("value-c"));
            tr.set(bytes("d"), bytes("value-d"));
            tr.clear(bytes("b"));

            assertEntries(tr.getRange(bytes("a"), bytes("d"), ReadTransaction.ROW_LIMIT_UNLIMITED, true).asList().join(),
                    "c=value-c", "a=second");
        }
    }

    @Test
    void shouldApplyLimitToLiveKeys() {
        // Behavior: Keys a, b, c and d are set, then b and c are cleared. Reading the range with limit 2 returns a
        // and d in both directions, because cleared keys do not count. With limit 1, a forward read returns a and a
        // reverse read returns d.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            tr.set(bytes("b"), bytes("value-b"));
            tr.set(bytes("c"), bytes("value-c"));
            tr.set(bytes("d"), bytes("value-d"));
            tr.clear(bytes("b"));
            tr.clear(bytes("c"));

            assertEntries(tr.getRange(bytes("a"), bytes("e"), 2, false).asList().join(), "a=value-a", "d=value-d");
            assertEntries(tr.getRange(bytes("a"), bytes("e"), 2, true).asList().join(), "d=value-d", "a=value-a");
            assertEntries(tr.getRange(bytes("a"), bytes("e"), 1, false).asList().join(), "a=value-a");
            assertEntries(tr.getRange(bytes("a"), bytes("e"), 1, true).asList().join(), "d=value-d");
        }
    }

    @Test
    void shouldGetReverseRangeWhenKeyHasMoreVersionsThanBlock() {
        // Behavior: Key b is set more times than one block can hold, and a and c are set once. Reading the range in
        // reverse returns c, b and a once each, and b has its last value.
        int versions = BranchRange.BLOCK_SIZE * 2;
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value-a"));
            for (int i = 1; i <= versions; i++) {
                tr.set(bytes("b"), bytes("value-" + i));
            }
            tr.set(bytes("c"), bytes("value-c"));

            assertEntries(tr.getRange(bytes("a"), bytes("d"), ReadTransaction.ROW_LIMIT_UNLIMITED, true).asList().join(),
                    "c=value-c", "b=value-" + versions, "a=value-a");
        }
    }

    @Test
    void shouldClearRangeLongerThanBlock() {
        // Behavior: More keys than one block can hold are set, then the range that holds them is cleared. Reading
        // the range returns nothing.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            for (int i = 0; i <= BranchRange.BLOCK_SIZE; i++) {
                tr.set(bytes(String.format("a%05d", i)), bytes("value"));
            }
            tr.clear(bytes("a"), bytes("b"));

            assertEntries(tr.getRange(bytes("a"), bytes("b")).asList().join());
        }
    }

    @Test
    void shouldRejectNegativeLimitInGetRange() {
        // Behavior: Reading a range with a negative limit throws IllegalArgumentException.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertThrows(IllegalArgumentException.class, () -> tr.getRange(bytes("a"), bytes("b"), -1, false));
        }
    }

    @Test
    void shouldRejectNullBoundsInGetRange() {
        // Behavior: Reading a range with a null begin or end key throws IllegalArgumentException.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertThrows(IllegalArgumentException.class, () -> tr.getRange((byte[]) null, bytes("b")));
            assertThrows(IllegalArgumentException.class, () -> tr.getRange(bytes("a"), (byte[]) null));
        }
    }
}
