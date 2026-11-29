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

package com.kronotop.bucket.index;

import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;

import java.util.List;

/**
 * Builds the FoundationDB keys of a compound index. Values passed to these methods must already be encoded.
 */
public final class CompoundIndexKeys {

    private CompoundIndexKeys() {
    }

    /**
     * Returns the entry key for encoded field values and an ObjectId.
     *
     * @param subspace the index's directory subspace
     * @param values   the encoded field values in index field order
     * @param objectId the document's ObjectId as bytes
     * @return the packed {@code (ENTRIES, val1, ..., valN, objectId)} key
     */
    public static byte[] entryKey(DirectorySubspace subspace, List<Object> values, byte[] objectId) {
        Object[] items = new Object[values.size() + 2];
        items[0] = IndexSubspaceMagic.ENTRIES.getValue();
        for (int i = 0; i < values.size(); i++) {
            items[i + 1] = values.get(i);
        }
        items[items.length - 1] = objectId;
        return subspace.pack(Tuple.from(items));
    }

    /**
     * Returns the prefix shared by all entries that start with the given encoded values. The values can
     * be all index fields or only the leading ones.
     *
     * @param subspace the index's directory subspace
     * @param values   the encoded leading field values in index field order
     * @return the packed {@code (ENTRIES, val1, ..., valK)} prefix
     */
    public static byte[] entryPrefix(DirectorySubspace subspace, List<Object> values) {
        Object[] items = new Object[values.size() + 1];
        items[0] = IndexSubspaceMagic.ENTRIES.getValue();
        for (int i = 0; i < values.size(); i++) {
            items[i + 1] = values.get(i);
        }
        return subspace.pack(Tuple.from(items));
    }

    /**
     * Returns the back pointer key that maps an ObjectId to one of its encoded value combinations.
     *
     * @param subspace the index's directory subspace
     * @param objectId the document's ObjectId as bytes
     * @param values   the encoded field values in index field order
     * @return the packed {@code (BACK_POINTER, objectId, val1, ..., valN)} key
     */
    public static byte[] backPointerKey(DirectorySubspace subspace, byte[] objectId, List<Object> values) {
        Object[] items = new Object[values.size() + 2];
        items[0] = IndexSubspaceMagic.BACK_POINTER.getValue();
        items[1] = objectId;
        for (int i = 0; i < values.size(); i++) {
            items[i + 2] = values.get(i);
        }
        return subspace.pack(Tuple.from(items));
    }
}
