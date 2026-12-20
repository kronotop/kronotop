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

import com.apple.foundationdb.tuple.ByteArrayUtil;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

// A history key is stored as: prefix, key, stamp (10 bytes), suffix (8 bytes). FoundationDB writes the versionstamp of
// the commit into the stamp, unless the versionstamp goes into the user key. The first 8 bytes of a versionstamp are
// the commit version. The suffix holds a sequence that orders the writes of one transaction, and the flags of the entry
// (alive, stamped value).
//
// If the user key holds the versionstamp, FoundationDB writes it there. The stamp is then 8 zero bytes and the offset of
// the versionstamp in the key (2 bytes). A commit version is never 0, so such a stamp is never a real one. Such an entry
// sorts before all other entries of the key. It is always the oldest one, because the key did not exist before its
// commit.
//
// The key is not escaped, because FoundationDB writes a versionstamp into it as raw bytes. Keys must be packed tuples,
// and keys of the same kind must have the same number of elements. If such a key is a prefix of another key, the longer
// one continues with 0xFF. The first byte of a stamp is always less than 0x80, so the entries of two keys never mix.
record HistoryKey(byte[] key, byte[] stamp, long suffix) {
    static final long DEAD = 0;
    static final long ALIVE = 1;

    // With this flag, the stored value holds an incomplete versionstamp and its 4-byte offset. A read fills in the
    // versionstamp from the stamp.
    static final long STAMPED_VALUE = 2;

    // FoundationDB writes a 10-byte versionstamp. The user version of a tuple versionstamp is not part of it.
    static final int VERSIONSTAMP_LENGTH = 10;

    private static final int TAIL_LENGTH = VERSIONSTAMP_LENGTH + Long.BYTES;
    private static final byte[] AFTER_LAST_VERSION = new byte[]{(byte) 0x80};

    // The stamp is 8 zero bytes and the given offset. FoundationDB overwrites it with the versionstamp, unless the
    // versionstamp goes into the user key.
    static byte[] pack(byte[] prefix, byte[] key, int stampOffset, long suffix) {
        return ByteBuffer.allocate(prefix.length + key.length + TAIL_LENGTH)
                .put(prefix)
                .put(key)
                .putLong(0)
                .putShort((short) stampOffset)
                .putLong(suffix)
                .array();
    }

    static HistoryKey unpack(byte[] prefix, byte[] packedKey) {
        int stamp = packedKey.length - TAIL_LENGTH;
        int suffix = stamp + VERSIONSTAMP_LENGTH;
        return new HistoryKey(
                Arrays.copyOfRange(packedKey, prefix.length, stamp),
                Arrays.copyOfRange(packedKey, stamp, suffix),
                ByteBuffer.wrap(packedKey).getLong(suffix)
        );
    }

    // Entries of the key with a version up to the given one sort before this bound. Newer entries sort after it. An
    // entry with a versionstamp in its key sorts before it at every version.
    static byte[] visibleEnd(byte[] prefix, byte[] key, long version) {
        // Long.MAX_VALUE + 1 overflows to 0x80 and seven zero bytes, which still sorts after every version.
        return ByteBuffer.allocate(prefix.length + key.length + Long.BYTES)
                .put(prefix)
                .put(key)
                .putLong(version + 1)
                .array();
    }

    // All entries of the key sort before this bound.
    static byte[] end(byte[] prefix, byte[] key) {
        return ByteArrayUtil.join(prefix, key, AFTER_LAST_VERSION);
    }

    // Returns true if the versionstamp is in the key.
    boolean isStampedKey() {
        return ByteBuffer.wrap(stamp).getLong() == 0;
    }

    // Returns the commit version of the entry.
    long version() {
        ByteBuffer buffer = ByteBuffer.wrap(stamp);
        long version = buffer.getLong();
        if (version != 0) {
            return version;
        }
        int offset = Short.toUnsignedInt(buffer.getShort());
        return ByteBuffer.wrap(key).getLong(offset);
    }

    boolean isAlive() {
        return (suffix & ALIVE) != 0;
    }

    // Returns the value that the entry stores. A versionstamped value gets its versionstamp from the stamp, and the
    // offset at its end is removed.
    byte[] value(byte[] storedValue) {
        if ((suffix & STAMPED_VALUE) == 0) {
            return storedValue;
        }
        int length = storedValue.length - Integer.BYTES;
        int offset = ByteBuffer.wrap(storedValue).order(ByteOrder.LITTLE_ENDIAN).getInt(length);
        byte[] value = Arrays.copyOf(storedValue, length);
        System.arraycopy(stamp, 0, value, offset, VERSIONSTAMP_LENGTH);
        return value;
    }
}
