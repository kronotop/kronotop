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

import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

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
}
