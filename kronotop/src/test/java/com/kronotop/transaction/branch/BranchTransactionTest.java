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
import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.Range;
import com.apple.foundationdb.ReadTransaction;
import com.apple.foundationdb.StreamingMode;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.BaseStandaloneInstanceTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BranchTransactionTest extends BaseStandaloneInstanceTest {
    private static final byte[] KEY = bytes("key");
    private static final byte[] USER_PREFIX = Tuple.from("user").pack();

    // 10 empty bytes for the versionstamp and a 4-byte offset of zero.
    private static final byte[] INCOMPLETE_VERSIONSTAMP_VALUE = new byte[14];

    private DirectorySubspace subspace;

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void assertEntries(List<KeyValue> entries, String... expected) {
        assertEquals(List.of(expected), format(entries));
    }

    private static void assertEntriesInBothDirections(Transaction reader, String... expected) {
        assertEntries(reader.getRange(bytes("a"), bytes("z")).asList().join(), expected);
        List<KeyValue> reversed = reader.getRange(bytes("a"), bytes("z"), ReadTransaction.ROW_LIMIT_UNLIMITED, true)
                .asList().join();
        assertEquals(List.of(expected).reversed(), format(reversed));
    }

    private static List<String> format(List<KeyValue> entries) {
        return entries.stream()
                .map(entry -> new String(entry.getKey(), StandardCharsets.UTF_8) + "="
                        + new String(entry.getValue(), StandardCharsets.UTF_8))
                .toList();
    }

    @BeforeEach
    void openSubspace() {
        subspace = createOrOpenSubspaceUnderCluster("branch-transaction-test");
    }

    private Transaction createTransaction() {
        return context.getFoundationDB().createTransaction();
    }

    // Returns the read version of a new transaction. A reader opened at this version sees every commit made before the
    // call.
    private long currentVersion() {
        try (Transaction tr = createTransaction()) {
            return tr.getReadVersion().join();
        }
    }

    // Returns the version to open a reader with. A history read uses the current read version.
    private long versionOf(ReadMode mode) {
        return mode == ReadMode.LATEST ? BranchTransaction.LATEST_VERSION : currentVersion();
    }

    // Returns 10 empty bytes for a versionstamp, followed by the given offset.
    private static byte[] emptyVersionstampedKey(int offset) {
        return ByteBuffer.allocate(14).order(ByteOrder.LITTLE_ENDIAN).putInt(10, offset).array();
    }

    // Writes and commits a versionstamped key, and returns the key with its real versionstamp.
    private byte[] commitVersionstampedKey() {
        try (Transaction tr = createTransaction()) {
            byte[] key = Tuple.from("user", Versionstamp.incomplete(0)).packWithVersionstamp();
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.mutate(MutationType.SET_VERSIONSTAMPED_KEY, key, bytes("value"));
            CompletableFuture<byte[]> versionstamp = tr.getVersionstamp();
            tr.commit().join();
            return Tuple.from("user", Versionstamp.complete(versionstamp.join())).pack();
        }
    }

    @TestLatestAndHistory
    void shouldGetValueAfterSet(ReadMode mode) {
        // Behavior: A key is set and committed. In a new transaction, the latest read and the history read both
        // return the value.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(KEY, bytes("value"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("value"), reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldGetLatestValueWhenKeyIsSetTwice(ReadMode mode) {
        // Behavior: The same key is set twice in one transaction, which then commits. In a new transaction, the
        // latest read and the history read both return the second value.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(KEY, bytes("first"));
            writer.set(KEY, bytes("second"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("second"), reader.get(KEY).join());
        }
    }

    @Test
    void shouldReadOwnWritesFromLatestBeforeCommit() {
        // Behavior: One transaction sets keys a and b, clears b and does not commit. In the same transaction,
        // reading a returns its value, reading b returns null, and a range read from a to z returns only a.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("1"));
            tr.set(bytes("b"), bytes("2"));
            tr.clear(bytes("b"));

            assertArrayEquals(bytes("1"), tr.get(bytes("a")).join());
            assertNull(tr.get(bytes("b")).join());
            assertEntries(tr.getRange(bytes("a"), bytes("z")).asList().join(), "a=1");
        }
    }

    @Test
    void shouldReadOwnWritesAtCommittedVersion() {
        // Behavior: One transaction sets keys a and b, clears b and commits. A new transaction opened at that commit
        // version gets the value of a and null for b, and a range read from a to z returns only a.
        long version;
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("1"));
            writer.set(bytes("b"), bytes("2"));
            writer.clear(bytes("b"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertArrayEquals(bytes("1"), reader.get(bytes("a")).join());
            assertNull(reader.get(bytes("b")).join());
            assertEntries(reader.getRange(bytes("a"), bytes("z")).asList().join(), "a=1");
        }
    }

    @TestLatestAndHistory
    void shouldReturnNullWhenKeyDoesNotExist(ReadMode mode) {
        // Behavior: The latest read and the history read both return null for a key that was never set.
        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertNull(reader.get(bytes("missing-key")).join());
        }
    }

    @TestLatestAndHistory
    void shouldReturnNullAfterClear(ReadMode mode) {
        // Behavior: A key is set and then cleared in the same transaction, which then commits. In a new
        // transaction, the latest read and the history read both return null.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(KEY, bytes("value"));
            writer.clear(KEY);
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertNull(reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldGetNewValueWhenClearedKeyIsSetAgain(ReadMode mode) {
        // Behavior: A key is set, cleared and set again in the same transaction, which then commits. In a new
        // transaction, the latest read and the history read both return the last value.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(KEY, bytes("old"));
            writer.clear(KEY);
            writer.set(KEY, bytes("new"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("new"), reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldSeeCommittedSetAndClearFromLaterTransactions(ReadMode mode) {
        // Behavior: One transaction sets a key and commits. A second transaction reads the value, clears the key
        // and commits. A third transaction reads the key and gets null. The latest read and the history read
        // give the same results.
        try (Transaction tr = createTransaction()) {
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.set(KEY, bytes("value"));
            tr.commit().join();
        }

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertArrayEquals(bytes("value"), reader.get(KEY).join());

            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.clear(KEY);
            tr.commit().join();
        }

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertNull(reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldClearKeysInRange(ReadMode mode) {
        // Behavior: Keys a, b and c are set, then the range from a to c is cleared in the same transaction, which
        // then commits. In a new transaction, the latest read and the history read both return null for a and b. c
        // keeps its value because the end of the range is exclusive.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("value-b"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.clear(bytes("a"), bytes("c"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertNull(reader.get(bytes("a")).join());
            assertNull(reader.get(bytes("b")).join());
            assertArrayEquals(bytes("value-c"), reader.get(bytes("c")).join());
        }
    }

    @SuppressWarnings("deprecation")
    @TestLatestAndHistory
    void shouldClearKeysWithPrefix(ReadMode mode) {
        // Behavior: Two keys start with "user:" and one key starts with "order:". The "user:" prefix is cleared in
        // the same transaction, which then commits. In a new transaction, the latest read and the history read both
        // return null for the user keys. The order key keeps its value.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("user:1"), bytes("first"));
            writer.set(bytes("user:2"), bytes("second"));
            writer.set(bytes("order:1"), bytes("order"));
            writer.clearRangeStartsWith(bytes("user:"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertNull(reader.get(bytes("user:1")).join());
            assertNull(reader.get(bytes("user:2")).join());
            assertArrayEquals(bytes("order"), reader.get(bytes("order:1")).join());
        }
    }

    @TestLatestAndHistory
    void shouldClearCommittedKeysInRange(ReadMode mode) {
        // Behavior: One transaction sets a and b and commits. A second transaction clears the range from a to c
        // and commits. In a third transaction, the latest read and the history read both return null for a and b.
        try (Transaction tr = createTransaction()) {
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("value-b"));
            tr.commit().join();
        }

        try (Transaction tr = createTransaction()) {
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.clear(bytes("a"), bytes("c"));
            tr.commit().join();
        }

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertNull(reader.get(bytes("a")).join());
            assertNull(reader.get(bytes("b")).join());
        }
    }

    @Test
    void shouldNotClearKeysOutsideSubspace() {
        // Behavior: Key b is written directly to FoundationDB, outside the branch. Clearing the range from a to c in
        // the branch does not remove it.
        try (Transaction tr = createTransaction()) {
            tr.set(bytes("b"), bytes("outside"));
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.clear(bytes("a"), bytes("c"));

            assertArrayEquals(bytes("outside"), tr.get(bytes("b")).join());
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

    @Test
    void shouldRejectWritesAtVersion() {
        // Behavior: A transaction opened at a version is read-only. Setting a key, clearing a key, clearing a range and
        // mutating a key all throw IllegalStateException.
        try (Transaction tr = new BranchTransaction(context, subspace, currentVersion())) {
            assertThrows(IllegalStateException.class, () -> tr.mutate(MutationType.ADD, KEY, new byte[]{1}));
            assertThrows(IllegalStateException.class, () -> tr.set(KEY, bytes("value")));
            assertThrows(IllegalStateException.class, () -> tr.clear(KEY));
            assertThrows(IllegalStateException.class, () -> tr.clear(bytes("a"), bytes("b")));
        }
    }

    @Test
    void shouldRejectUnsupportedReadsAtVersion() {
        // Behavior: In a transaction opened at a version, watching a key, estimating the size of a range, reading split
        // points, reading blob granule ranges and reading a mapped range all throw UnsupportedOperationException.
        KeySelector begin = KeySelector.firstGreaterOrEqual(bytes("a"));
        KeySelector end = KeySelector.firstGreaterOrEqual(bytes("b"));
        try (Transaction tr = new BranchTransaction(context, subspace, currentVersion())) {
            assertThrows(UnsupportedOperationException.class, () -> tr.watch(KEY));
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.getEstimatedRangeSizeBytes(bytes("a"), bytes("b")));
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.getRangeSplitPoints(bytes("a"), bytes("b"), 1_000));
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.getBlobGranuleRanges(bytes("a"), bytes("b"), 10));
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.getMappedRange(begin, end, bytes("mapper"), 10, false, StreamingMode.ITERATOR));
        }
    }

    @Test
    void shouldGetRangeSplitPoints() {
        // Behavior: Reading the split points of the range from a to z returns a as the first key and z as the last key.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            List<byte[]> keys = tr.getRangeSplitPoints(bytes("a"), bytes("z"), 1_000_000).join().getKeys();

            assertArrayEquals(bytes("a"), keys.getFirst());
            assertArrayEquals(bytes("z"), keys.getLast());
        }
    }

    @TestLatestAndHistory
    void shouldResolveKeySelectors(ReadMode mode) {
        // Behavior: Keys a, b, c and d are set, then b is cleared and the transaction commits. In a new transaction,
        // key selectors skip b in both the latest read and the history read. A selector that moves before a resolves
        // to the empty key. A selector that moves after d resolves to 0xFF.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            for (String key : List.of("a", "b", "c", "d")) {
                writer.set(bytes(key), bytes("value"));
            }
            writer.clear(bytes("b"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("c"), reader.getKey(KeySelector.firstGreaterOrEqual(bytes("b"))).join());
            assertArrayEquals(bytes("c"), reader.getKey(KeySelector.firstGreaterOrEqual(bytes("c"))).join());
            assertArrayEquals(bytes("d"), reader.getKey(KeySelector.firstGreaterThan(bytes("c"))).join());
            assertArrayEquals(bytes("a"), reader.getKey(KeySelector.lastLessThan(bytes("c"))).join());
            assertArrayEquals(bytes("c"), reader.getKey(KeySelector.lastLessOrEqual(bytes("c"))).join());
            assertArrayEquals(bytes("d"), reader.getKey(KeySelector.firstGreaterOrEqual(bytes("a")).add(2)).join());
            assertArrayEquals(bytes("a"), reader.getKey(KeySelector.lastLessOrEqual(bytes("d")).add(-2)).join());
            assertArrayEquals(new byte[]{}, reader.getKey(KeySelector.lastLessThan(bytes("a"))).join());
            assertArrayEquals(new byte[]{(byte) 0xFF}, reader.getKey(KeySelector.firstGreaterThan(bytes("d"))).join());
        }
    }

    @TestLatestAndHistory
    void shouldGetRangeWithKeySelectors(ReadMode mode) {
        // Behavior: Keys a, b, c and d are set and committed. In a new transaction, the latest read and the history
        // read return the same keys for each pair of selectors, and apply the limit and the reverse order. A begin
        // selector that moves before a starts from a. An end selector that moves after d includes d.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            for (String key : List.of("a", "b", "c", "d")) {
                writer.set(bytes(key), bytes("value"));
            }
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertEntries(reader.getRange(KeySelector.firstGreaterThan(bytes("a")),
                    KeySelector.firstGreaterThan(bytes("c"))).asList().join(), "b=value", "c=value");
            assertEntries(reader.getRange(KeySelector.lastLessThan(bytes("c")),
                    KeySelector.lastLessOrEqual(bytes("d"))).asList().join(), "b=value", "c=value");
            assertEntries(reader.getRange(KeySelector.lastLessThan(bytes("a")),
                            KeySelector.firstGreaterThan(bytes("d")).add(1)).asList().join(),
                    "a=value", "b=value", "c=value", "d=value");
            assertEntries(reader.getRange(KeySelector.lastLessThan(bytes("b")),
                    KeySelector.firstGreaterOrEqual(bytes("d")), 2, true).asList().join(), "c=value", "b=value");
        }
    }

    @Test
    void shouldResolveKeySelectorPastLastKeyBeforeCommit() {
        // Behavior: One transaction sets keys a and b and does not commit. In the same transaction, a selector that
        // moves after b resolves to 0xFF.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value"));
            tr.set(bytes("b"), bytes("value"));

            assertArrayEquals(new byte[]{(byte) 0xFF}, tr.getKey(KeySelector.firstGreaterThan(bytes("b"))).join());
        }
    }

    @Test
    void shouldResolveSnapshotKeySelectorPastLastKeyBeforeCommit() {
        // Behavior: One transaction sets keys a and b and does not commit. A snapshot of the same transaction
        // resolves a selector that moves after b to 0xFF.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value"));
            tr.set(bytes("b"), bytes("value"));

            assertArrayEquals(new byte[]{(byte) 0xFF},
                    tr.snapshot().getKey(KeySelector.firstGreaterThan(bytes("b"))).join());
        }
    }

    @Test
    void shouldGetRangeWithKeySelectorPastLastKeyBeforeCommit() {
        // Behavior: One transaction sets keys a, b, c and d and does not commit. In the same transaction, a range
        // read returns all four keys when its begin selector moves before a and its end selector moves after d.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            for (String key : List.of("a", "b", "c", "d")) {
                tr.set(bytes(key), bytes("value"));
            }

            assertEntries(tr.getRange(KeySelector.lastLessThan(bytes("a")),
                            KeySelector.firstGreaterThan(bytes("d")).add(1)).asList().join(),
                    "a=value", "b=value", "c=value", "d=value");
        }
    }

    @Test
    void shouldResolveKeySelectorPastLastKeyAfterSettingNewSmallerKey() {
        // Behavior: Key b is set and committed. A new transaction sets key a, which was never set before, and does
        // not commit. In the same transaction, a selector that moves after b resolves to 0xFF.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("b"), bytes("value"));
            writer.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(bytes("a"), bytes("value"));

            assertArrayEquals(new byte[]{(byte) 0xFF}, tr.getKey(KeySelector.firstGreaterThan(bytes("b"))).join());
        }
    }

    @TestLatestAndHistory
    void shouldReadFromSnapshot(ReadMode mode) {
        // Behavior: Keys a and b are set and committed. In a new transaction, a snapshot of the latest read and a
        // snapshot of the history read both return the value of a, and a range read from a to c returns a and b.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("value-b"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            ReadTransaction snapshot = reader.snapshot();
            assertTrue(snapshot.isSnapshot());
            assertArrayEquals(bytes("value-a"), snapshot.get(bytes("a")).join());
            assertEntries(snapshot.getRange(bytes("a"), bytes("c")).asList().join(), "a=value-a", "b=value-b");
        }
    }

    @Test
    void shouldNotConflictWhenKeyIsReadFromSnapshot() {
        // Behavior: A transaction reads a key from its snapshot. Another transaction changes that key and commits. The
        // first transaction then writes a different key and commits without a conflict.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertNull(tr.snapshot().get(KEY).join());

            try (Transaction other = new BranchTransaction(context, subspace)) {
                other.set(KEY, bytes("value"));
                other.commit().join();
            }

            tr.set(bytes("another-key"), bytes("value"));
            assertDoesNotThrow(() -> tr.commit().join());
        }
    }

    @Test
    void shouldReportSnapshotAtVersion() {
        // Behavior: In a transaction opened at a version, isSnapshot returns true, and adding a read conflict key or a
        // read conflict range returns false. In a transaction at the latest version, isSnapshot returns false.
        try (Transaction tr = new BranchTransaction(context, subspace, currentVersion())) {
            assertTrue(tr.isSnapshot());
            assertFalse(tr.addReadConflictKeyIfNotSnapshot(KEY));
            assertFalse(tr.addReadConflictRangeIfNotSnapshot(bytes("a"), bytes("z")));
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertFalse(tr.isSnapshot());
        }
    }

    @Test
    void shouldNotConflictWhenRangeIsReadAtVersion() {
        // Behavior: A transaction opened at a version reads the range from a to z, which is empty. Another transaction
        // sets b inside that range and commits. The first transaction then writes a key outside the branch and commits
        // without a conflict.
        long version = currentVersion();
        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, version);
            assertEntries(reader.getRange(bytes("a"), bytes("z")).asList().join());

            try (Transaction other = new BranchTransaction(context, subspace)) {
                other.set(bytes("b"), bytes("value"));
                other.commit().join();
            }

            tr.set(subspace.pack(Tuple.from("outside")), bytes("value"));
            assertDoesNotThrow(() -> tr.commit().join());
        }
    }

    @Test
    void shouldGetKeyAfterClearedKeysLongerThanBlock() {
        // Behavior: More cleared keys than one block can hold come before a key that still has a value, and the
        // transaction commits. In a new transaction, reading the range from the history returns only that key.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            for (int i = 0; i <= BranchRange.BLOCK_SIZE; i++) {
                writer.clear(bytes(String.format("a%05d", i)));
            }
            writer.set(bytes("b"), bytes("value-b"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, currentVersion())) {
            assertEntries(reader.getRange(bytes("a"), bytes("c")).asList().join(), "b=value-b");
        }
    }

    @TestLatestAndHistory
    void shouldGetRangeInReverse(ReadMode mode) {
        // Behavior: Keys a, b, c and d are set, a is set twice, b is cleared and the transaction commits. In a new
        // transaction, for the range from a to d in reverse, the latest read and the history read both return c,
        // then a with its second value. d is left out because the end of the range is exclusive.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("first"));
            writer.set(bytes("a"), bytes("second"));
            writer.set(bytes("b"), bytes("value-b"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.set(bytes("d"), bytes("value-d"));
            writer.clear(bytes("b"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertEntries(reader.getRange(bytes("a"), bytes("d"), ReadTransaction.ROW_LIMIT_UNLIMITED, true).asList().join(),
                    "c=value-c", "a=second");
        }
    }

    @TestLatestAndHistory
    void shouldApplyLimitToLiveKeys(ReadMode mode) {
        // Behavior: Keys a, b, c and d are set, then b and c are cleared and the transaction commits. In a new
        // transaction, reading the range with limit 2 returns a and d in both directions, because cleared keys do
        // not count. With limit 1, a forward read returns a and a reverse read returns d. The latest read and the
        // history read give the same results.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("value-b"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.set(bytes("d"), bytes("value-d"));
            writer.clear(bytes("b"));
            writer.clear(bytes("c"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertEntries(reader.getRange(bytes("a"), bytes("e"), 2, false).asList().join(), "a=value-a", "d=value-d");
            assertEntries(reader.getRange(bytes("a"), bytes("e"), 2, true).asList().join(), "d=value-d", "a=value-a");
            assertEntries(reader.getRange(bytes("a"), bytes("e"), 1, false).asList().join(), "a=value-a");
            assertEntries(reader.getRange(bytes("a"), bytes("e"), 1, true).asList().join(), "d=value-d");
        }
    }

    @Test
    void shouldClearRangeLongerThanBlock() {
        // Behavior: More keys than one block can hold are set, then the range that holds them is cleared and the
        // transaction commits. In a new transaction, reading the range from the history returns nothing.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            for (int i = 0; i <= BranchRange.BLOCK_SIZE; i++) {
                writer.set(bytes(String.format("a%05d", i)), bytes("value"));
            }
            writer.clear(bytes("a"), bytes("b"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, currentVersion())) {
            assertEntries(reader.getRange(bytes("a"), bytes("b")).asList().join());
        }
    }

    @Test
    void shouldGetOldValueWhenKeyIsUpdatedAfterVersion() {
        // Behavior: Keys a, b and c are set and committed, and the commit version is taken. Another transaction then
        // updates b and commits. Reading b at the taken version returns its old value. A range read at that version
        // returns a, b with its old value, and c in both directions.
        long version;
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("old"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction laterWriter = new BranchTransaction(context, subspace)) {
            laterWriter.set(bytes("b"), bytes("new"));
            laterWriter.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertArrayEquals(bytes("old"), reader.get(bytes("b")).join());
            assertEntriesInBothDirections(reader, "a=value-a", "b=old", "c=value-c");
        }
    }

    @Test
    void shouldGetValueWhenKeyIsClearedAfterVersion() {
        // Behavior: Keys a, b and c are set and committed, and the commit version is taken. Another transaction then
        // clears b and commits. Reading b at the taken version still returns its value. A range read at that version
        // returns all three keys in both directions.
        long version;
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("b"), bytes("value-b"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction laterWriter = new BranchTransaction(context, subspace)) {
            laterWriter.clear(bytes("b"));
            laterWriter.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertArrayEquals(bytes("value-b"), reader.get(bytes("b")).join());
            assertEntriesInBothDirections(reader, "a=value-a", "b=value-b", "c=value-c");
        }
    }

    @Test
    void shouldNotReturnKeyCreatedAfterVersion() {
        // Behavior: Keys a and c are set and committed, and the commit version is taken. Another transaction then
        // sets b for the first time and commits. Reading b at the taken version returns null. A range read at that
        // version returns only a and c in both directions.
        long version;
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("c"), bytes("value-c"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction laterWriter = new BranchTransaction(context, subspace)) {
            laterWriter.set(bytes("b"), bytes("value-b"));
            laterWriter.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertNull(reader.get(bytes("b")).join());
            assertEntriesInBothDirections(reader, "a=value-a", "c=value-c");
        }
    }

    @Test
    void shouldGetOldValueWhenNewerVersionsAreLongerThanBlock() {
        // Behavior: Key b is set more times than one block can hold, keys a and c are set once, the transaction
        // commits and its commit version is taken. Another transaction then sets b more times than two blocks can
        // hold and commits. A range read at the taken version returns a, b with its last value at that version, and
        // c in both directions.
        int oldVersions = BranchRange.BLOCK_SIZE + 1;
        int newVersions = BranchRange.BLOCK_SIZE * 2 + 1;
        long version;
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value-a"));
            writer.set(bytes("c"), bytes("value-c"));
            for (int i = 1; i <= oldVersions; i++) {
                writer.set(bytes("b"), bytes("old-" + i));
            }
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction laterWriter = new BranchTransaction(context, subspace)) {
            for (int i = 1; i <= newVersions; i++) {
                laterWriter.set(bytes("b"), bytes("new-" + i));
            }
            laterWriter.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertEntriesInBothDirections(reader, "a=value-a", "b=old-" + oldVersions, "c=value-c");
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
            assertThrows(IllegalArgumentException.class, () -> tr.getRange(null, bytes("b")));
            assertThrows(IllegalArgumentException.class, () -> tr.getRange(bytes("a"), null));
        }
    }

    @TestLatestAndHistory
    void shouldReadVersionstampedKeyAfterCommit(ReadMode mode) {
        // Behavior: A key with an incomplete versionstamp is written and committed. The latest read and the history
        // read both find the key by its real versionstamp. A range read over the "user" prefix returns that key and
        // value.
        byte[] key = commitVersionstampedKey();

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertArrayEquals(bytes("value"), reader.get(key).join());
            assertEquals(List.of(new KeyValue(key, bytes("value"))),
                    reader.getRange(Range.startsWith(USER_PREFIX)).asList().join());
        }
    }

    @Test
    void shouldNotReturnVersionstampedKeyCreatedAfterVersion() {
        // Behavior: A read version is taken, then a key with a versionstamp is written and committed. Reading the key
        // at that version returns null, and a range read over the "user" prefix is empty.
        long version;
        try (Transaction tr = createTransaction()) {
            version = tr.getReadVersion().join();
        }
        byte[] key = commitVersionstampedKey();

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, version);
            assertNull(reader.get(key).join());
            assertEquals(List.of(), reader.getRange(Range.startsWith(USER_PREFIX)).asList().join());
        }
    }

    @TestLatestAndHistory
    void shouldReturnNullAfterClearingVersionstampedKey(ReadMode mode) {
        // Behavior: A key with a versionstamp is written and committed, then another transaction clears it and
        // commits. In a new transaction, the latest read and the history read both return null for the key, and a
        // range read over the "user" prefix is empty.
        byte[] key = commitVersionstampedKey();

        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.clear(key);
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertNull(reader.get(key).join());
            assertEquals(List.of(), reader.getRange(Range.startsWith(USER_PREFIX)).asList().join());
        }
    }

    @Test
    void shouldRejectInvalidVersionstampOffset() {
        // Behavior: Writing a versionstamped key throws IllegalArgumentException when the key is too short to hold a
        // versionstamp, when the offset is negative, and when the versionstamp does not fit between the offset and the
        // end of the key.
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            for (byte[] key : List.of(new byte[3], new byte[13], emptyVersionstampedKey(-1), emptyVersionstampedKey(1))) {
                assertThrows(IllegalArgumentException.class,
                        () -> tr.mutate(MutationType.SET_VERSIONSTAMPED_KEY, key, bytes("value")));
            }
        }
    }

    @TestLatestAndHistory
    void shouldReadVersionstampedValueAfterCommit(ReadMode mode) {
        // Behavior: A transaction writes a key with an incomplete versionstamp as its value and commits. The latest
        // read and the history read both return the real versionstamp. A range read over the key returns the same
        // value.
        byte[] expected;
        try (Transaction tr = createTransaction()) {
            Transaction writer = new BranchTransaction(subspace, tr, BranchTransaction.LATEST_VERSION);
            writer.mutate(MutationType.SET_VERSIONSTAMPED_VALUE, KEY, INCOMPLETE_VERSIONSTAMP_VALUE);
            CompletableFuture<byte[]> versionstamp = tr.getVersionstamp();
            tr.commit().join();
            expected = versionstamp.join();
        }

        try (Transaction tr = createTransaction()) {
            Transaction reader = new BranchTransaction(subspace, tr, versionOf(mode));
            assertArrayEquals(expected, reader.get(KEY).join());
            assertEquals(List.of(new KeyValue(KEY, expected)),
                    reader.getRange(Range.startsWith(KEY)).asList().join());
        }
    }

    @Test
    void shouldReturnOldValueBeforeVersionstampedValue() {
        // Behavior: A key is set and committed, and the commit version is taken. Another transaction replaces the value
        // with a versionstamp and commits. Reading the key at the taken version returns the old value.
        long version;
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.set(KEY, bytes("old"));
            tr.commit().join();
            version = tr.getCommittedVersion();
        }
        try (Transaction tr = new BranchTransaction(context, subspace)) {
            tr.mutate(MutationType.SET_VERSIONSTAMPED_VALUE, KEY, INCOMPLETE_VERSIONSTAMP_VALUE);
            tr.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, version)) {
            assertArrayEquals(bytes("old"), reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldFollowCommitOrderOfConcurrentWrites(ReadMode mode) {
        // Behavior: Two transactions set the same key without reading it. The first one writes first but commits
        // last. In a new transaction, the latest read and the history read both return the value of the last commit.
        try (Transaction first = new BranchTransaction(context, subspace);
             Transaction second = new BranchTransaction(context, subspace)) {
            first.set(KEY, bytes("first"));
            second.set(KEY, bytes("second"));
            second.commit().join();
            first.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("first"), reader.get(KEY).join());
        }
    }

    @TestLatestAndHistory
    void shouldSeparateKeysWithZeroByte(ReadMode mode) {
        // Behavior: One key is "a" and another key is "a", a zero byte and "b". The two keys are set twice, one after
        // the other, and the transaction commits. In a new transaction, the latest read and the history read return
        // the second value of each key. A range read returns the shorter key first, and the longer key first in
        // reverse.
        byte[] shorter = Tuple.from("a").pack();
        byte[] longer = Tuple.from("a\0b").pack();
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            for (String value : List.of("first", "second")) {
                writer.set(shorter, bytes(value + "-shorter"));
                writer.set(longer, bytes(value + "-longer"));
            }
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            assertArrayEquals(bytes("second-shorter"), reader.get(shorter).join());
            assertArrayEquals(bytes("second-longer"), reader.get(longer).join());

            List<KeyValue> expected = List.of(
                    new KeyValue(shorter, bytes("second-shorter")),
                    new KeyValue(longer, bytes("second-longer"))
            );
            Range range = new Range(shorter, Tuple.from("b").pack());
            assertEquals(expected, reader.getRange(range).asList().join());
            assertEquals(expected.reversed(),
                    reader.getRange(range, ReadTransaction.ROW_LIMIT_UNLIMITED, true).asList().join());
        }
    }

    @TestLatestAndHistory
    void shouldStartAfterPrefix(ReadMode mode) {
        // Behavior: One key starts with the "user" prefix and is committed. The prefix itself is not a key. In a new
        // transaction, a range that starts after the prefix returns the key, and reading the prefix returns null. The
        // latest read and the history read give the same results.
        byte[] key = Tuple.from("user", "name").pack();
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(key, bytes("value"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, subspace, versionOf(mode))) {
            KeySelector begin = KeySelector.firstGreaterThan(USER_PREFIX);
            KeySelector end = KeySelector.firstGreaterOrEqual(ByteArrayUtil.strinc(USER_PREFIX));
            assertEquals(List.of(new KeyValue(key, bytes("value"))), reader.getRange(begin, end).asList().join());
            assertNull(reader.get(USER_PREFIX).join());
        }
    }

    @Test
    void shouldGetThroughAncestors() {
        // Behavior: An ancestor holds keys a, b and c. A transaction opened with that ancestor sets b to a new value,
        // clears c and commits. A new transaction opened with the same ancestor gets the value of the ancestor for a,
        // the new value for b and null for c.
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long version;
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("parent-a"));
            writer.set(bytes("b"), bytes("parent-b"));
            writer.set(bytes("c"), bytes("parent-c"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, version));

        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.set(bytes("b"), bytes("own-b"));
            writer.clear(bytes("c"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, ancestors, subspace)) {
            assertArrayEquals(bytes("parent-a"), reader.get(bytes("a")).join());
            assertArrayEquals(bytes("own-b"), reader.get(bytes("b")).join());
            assertNull(reader.get(bytes("c")).join());
        }
    }

    @Test
    void shouldGetRangeThroughAncestors() {
        // Behavior: The oldest ancestor sets keys a, b, c, d and e. The nearest ancestor sets b again and clears c.
        // The subspace of the transaction sets d again, clears e and sets f. A range read returns a from the oldest
        // ancestor, b from the nearest one, and d and f from the subspace of the transaction, in both directions.
        // With limit 2, a forward read returns a and b, and a reverse read returns f and d.
        DirectorySubspace grandparent = createOrOpenSubspaceUnderCluster("branch-transaction-test-grandparent");
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long grandparentVersion;
        try (Transaction writer = new BranchTransaction(context, grandparent)) {
            for (String key : List.of("a", "b", "c", "d", "e")) {
                writer.set(bytes(key), bytes("grandparent"));
            }
            writer.commit().join();
            grandparentVersion = writer.getCommittedVersion();
        }
        BranchTransaction.Ancestor oldest = new BranchTransaction.Ancestor(grandparent, grandparentVersion);

        long parentVersion;
        try (Transaction writer = new BranchTransaction(context, List.of(oldest), parent)) {
            writer.set(bytes("b"), bytes("parent"));
            writer.clear(bytes("c"));
            writer.commit().join();
            parentVersion = writer.getCommittedVersion();
        }
        List<BranchTransaction.Ancestor> ancestors = List.of(oldest, new BranchTransaction.Ancestor(parent, parentVersion));

        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.set(bytes("d"), bytes("own"));
            writer.clear(bytes("e"));
            writer.set(bytes("f"), bytes("own"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, ancestors, subspace)) {
            assertEntriesInBothDirections(reader, "a=grandparent", "b=parent", "d=own", "f=own");
            assertEntries(reader.getRange(bytes("a"), bytes("z"), 2, false).asList().join(), "a=grandparent", "b=parent");
            assertEntries(reader.getRange(bytes("a"), bytes("z"), 2, true).asList().join(), "f=own", "d=own");
        }
    }

    @Test
    void shouldReadAncestorAtBranchVersion() {
        // Behavior: An ancestor sets key a and commits, and its commit version is taken. The ancestor then sets a
        // again and sets a new key b. A transaction opened with the ancestor at the taken version gets the first value
        // of a and null for b, and a range read returns only a with its first value.
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long version;
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("old"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("new"));
            writer.set(bytes("b"), bytes("new"));
            writer.commit().join();
        }

        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, version));
        try (Transaction reader = new BranchTransaction(context, ancestors, subspace)) {
            assertArrayEquals(bytes("old"), reader.get(bytes("a")).join());
            assertNull(reader.get(bytes("b")).join());
            assertEntries(reader.getRange(bytes("a"), bytes("z")).asList().join(), "a=old");
        }
    }

    @Test
    void shouldReadOwnWritesWithAncestorsBeforeCommit() {
        // Behavior: An ancestor holds keys a and b. A transaction opened with that ancestor sets c, clears a and does
        // not commit. In the same transaction, reading a returns null, reading c returns its value, and a range read
        // returns b and c.
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long version;
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("parent-a"));
            writer.set(bytes("b"), bytes("parent-b"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }

        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, version));
        try (Transaction tr = new BranchTransaction(context, ancestors, subspace)) {
            tr.set(bytes("c"), bytes("own-c"));
            tr.clear(bytes("a"));

            assertNull(tr.get(bytes("a")).join());
            assertArrayEquals(bytes("own-c"), tr.get(bytes("c")).join());
            assertEntries(tr.getRange(bytes("a"), bytes("z")).asList().join(), "b=parent-b", "c=own-c");
        }
    }

    @Test
    void shouldClearRangeThroughAncestors() {
        // Behavior: An ancestor holds keys a and b, and the subspace of the transaction holds c. A transaction opened
        // with that ancestor clears the range from a to z and commits. A new transaction opened with the same ancestor
        // reads an empty range in both directions.
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long version;
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("parent-a"));
            writer.set(bytes("b"), bytes("parent-b"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, version));
        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.set(bytes("c"), bytes("own-c"));
            writer.commit().join();
        }

        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.clear(bytes("a"), bytes("z"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, ancestors, subspace)) {
            assertEntriesInBothDirections(reader);
        }
    }

    @Test
    void shouldReadSelfAtVersionWithAncestors() {
        // Behavior: An ancestor holds key a. The subspace of the transaction sets b and commits, and the commit
        // version is taken. Then b is set again. A transaction opened with the ancestor and at the taken version reads
        // a and the first value of b.
        DirectorySubspace parent = createOrOpenSubspaceUnderCluster("branch-transaction-test-parent");
        long parentVersion;
        try (Transaction writer = new BranchTransaction(context, parent)) {
            writer.set(bytes("a"), bytes("parent-a"));
            writer.commit().join();
            parentVersion = writer.getCommittedVersion();
        }
        List<BranchTransaction.Ancestor> ancestors = List.of(new BranchTransaction.Ancestor(parent, parentVersion));

        long version;
        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.set(bytes("b"), bytes("old"));
            writer.commit().join();
            version = writer.getCommittedVersion();
        }
        try (Transaction writer = new BranchTransaction(context, ancestors, subspace)) {
            writer.set(bytes("b"), bytes("new"));
            writer.commit().join();
        }

        try (Transaction reader = new BranchTransaction(context, ancestors, subspace, version)) {
            assertEntries(reader.getRange(bytes("a"), bytes("z")).asList().join(), "a=parent-a", "b=old");
        }
    }

    @Test
    void shouldRejectAtomicMutations() {
        // Behavior: Key a is set and committed. In a new transaction at the latest version, adding to a and
        // compare-and-clear on a both throw UnsupportedOperationException, and reading a still returns its value.
        try (Transaction writer = new BranchTransaction(context, subspace)) {
            writer.set(bytes("a"), bytes("value"));
            writer.commit().join();
        }

        try (Transaction tr = new BranchTransaction(context, subspace)) {
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.mutate(MutationType.ADD, bytes("a"), new byte[]{1}));
            assertThrows(UnsupportedOperationException.class,
                    () -> tr.mutate(MutationType.COMPARE_AND_CLEAR, bytes("a"), bytes("value")));
            assertArrayEquals(bytes("value"), tr.get(bytes("a")).join());
        }
    }

    // Runs the test twice: once with the latest read and once with the history read.
    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @ParameterizedTest
    @EnumSource(ReadMode.class)
    private @interface TestLatestAndHistory {
    }

    private enum ReadMode {LATEST, HISTORY}
}
