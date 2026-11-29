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

/**
 * Builds the FoundationDB keys of a single field index. Values passed to these methods must already be encoded.
 */
public final class SingleFieldIndexKeys {

    private SingleFieldIndexKeys() {
    }

    /**
     * Returns the entry key for an encoded value and an ObjectId.
     *
     * @param subspace the index's directory subspace
     * @param value    the encoded index value
     * @param objectId the document's ObjectId as bytes
     * @return the packed {@code (ENTRIES, value, objectId)} key
     */
    public static byte[] entryKey(DirectorySubspace subspace, Object value, byte[] objectId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue(), value, objectId));
    }

    /**
     * Returns the prefix shared by all entries with the given encoded value.
     *
     * @param subspace the index's directory subspace
     * @param value    the encoded index value
     * @return the packed {@code (ENTRIES, value)} prefix
     */
    public static byte[] entryPrefix(DirectorySubspace subspace, Object value) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue(), value));
    }

    /**
     * Returns the prefix shared by all entries of the index.
     *
     * @param subspace the index's directory subspace
     * @return the packed {@code (ENTRIES)} prefix
     */
    public static byte[] entriesPrefix(DirectorySubspace subspace) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue()));
    }

    /**
     * Returns the back pointer key that maps an ObjectId to one of its encoded values.
     *
     * @param subspace the index's directory subspace
     * @param objectId the document's ObjectId as bytes
     * @param value    the encoded index value
     * @return the packed {@code (BACK_POINTER, objectId, value)} key
     */
    public static byte[] backPointerKey(DirectorySubspace subspace, byte[] objectId, Object value) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.BACK_POINTER.getValue(), objectId, value));
    }

    /**
     * Returns the prefix shared by all back pointers of an ObjectId.
     *
     * @param subspace the index's directory subspace
     * @param objectId the document's ObjectId as bytes
     * @return the packed {@code (BACK_POINTER, objectId)} prefix
     */
    public static byte[] backPointerPrefix(DirectorySubspace subspace, byte[] objectId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.BACK_POINTER.getValue(), objectId));
    }
}
