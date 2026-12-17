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

import com.apple.foundationdb.tuple.ByteArrayUtil;

import java.nio.ByteBuffer;
import java.util.Arrays;

// A history key is stored as: prefix, key, version (8 bytes), suffix (8 bytes). The key is not escaped, because
// FoundationDB writes a versionstamp into it as raw bytes.
//
// Keys must be packed tuples, and keys of the same kind must have the same number of elements. If such a key is a prefix
// of another key, the longer one continues with 0xFF. The first byte of a version is always less than 0x80, so the
// entries of two keys never mix.
record HistoryKey(byte[] key, long version, long suffix) {
    static final long DEAD = 0;
    static final long ALIVE = 1;

    private static final int TAIL_LENGTH = 2 * Long.BYTES;
    private static final byte[] AFTER_LAST_VERSION = new byte[]{(byte) 0x80};

    static byte[] pack(byte[] prefix, byte[] key, long version, long suffix) {
        return ByteBuffer.allocate(prefix.length + key.length + TAIL_LENGTH)
                .put(prefix)
                .put(key)
                .putLong(version)
                .putLong(suffix)
                .array();
    }

    static HistoryKey unpack(byte[] prefix, byte[] packedKey) {
        int tail = packedKey.length - TAIL_LENGTH;
        ByteBuffer buffer = ByteBuffer.wrap(packedKey);
        return new HistoryKey(
                Arrays.copyOfRange(packedKey, prefix.length, tail),
                buffer.getLong(tail),
                buffer.getLong(tail + Long.BYTES)
        );
    }

    // Entries of the key with a version up to the given one sort before this bound. Newer entries sort after it.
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

    boolean isAlive() {
        return (suffix & 1) == ALIVE;
    }
}
